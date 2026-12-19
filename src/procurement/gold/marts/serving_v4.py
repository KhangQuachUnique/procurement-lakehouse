"""Small, complete V4 annual serving frames and incremental publication."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import date
from time import monotonic
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sqlalchemy import Engine

from procurement.common.boundaries import VN34
from procurement.common.sql import identifier
from procurement.gold.control.releases import GoldRelease, GoldReleaseStore
from procurement.gold.control.watermarks import GoldWatermarkStore
from procurement.gold.marts.trends_v4 import COHORT, MONTHLY
from procurement.gold.period_v4 import YTD, period_end

COUNTRY = "v4_country_year"
LOCAL = "v4_province_year"
JOIN = ["release_id", "as_of", "observation_year"]


def serving_frames(
    country: DataFrame, provinces: DataFrame, bidders: DataFrame, lifecycle: DataFrame
) -> dict[str, DataFrame]:
    # Reduce states before joining. Bidders are distinct at year grain, never summed across months.
    states = lifecycle.groupBy(*JOIN).agg(
        *[
            F.sum(c).alias(c)
            for c in (
                "notices",
                "opened",
                "completed",
                "successful",
                "backlog",
                "duration_total",
                "duration_n",
            )
        ]
    )
    attributed = provinces.groupBy(*JOIN).agg(F.sum("award_vnd").alias("attributed_vnd"))
    national = (
        country.join(bidders, JOIN, "full")
        .join(states, JOIN, "full")
        .join(attributed, JOIN, "full")
    )
    names = provinces.sparkSession.createDataFrame(
        [("GEO_VN34_" + k, v[0]) for k, v in VN34.items()], "geography_key string, province string"
    )
    local = provinces.join(F.broadcast(names), "geography_key", "left")
    return {COUNTRY: national, LOCAL: local}


def _check_periods(rows, years):
    months = rows[MONTHLY]
    cohorts = rows[COHORT]
    expected_months = {(y, m) for y in years for m in range(1, period_end(y).month + 1)}
    if (
        len(months) != len(expected_months)
        or {(r.observation_year, r.month_no) for r in months} != expected_months
    ):
        raise ValueError("Missing or duplicate month")
    expected = {(y, c) for y in years for c in years if c <= y}
    if (
        len(cohorts) != len(expected)
        or {(r.observation_year, r.first_year) for r in cohorts} != expected
    ):
        raise ValueError("Missing or duplicate cohort")
    sizes = {c.first_year: c.cohort_size for c in cohorts if c.first_year == c.observation_year}
    for r in rows[COUNTRY]:
        periods = [m for m in months if m.observation_year == r.observation_year]
        groups = [c for c in cohorts if c.observation_year == r.observation_year]
        if any(
            m.period != date(r.observation_year, m.month_no, 1)
            or m.participations != m.wins + m.losses + m.pending + m.unknown
            or not 0 <= m.successful <= m.completed <= m.opened <= m.notices
            or not 0
            <= m.single_rounds + m.three_plus_rounds
            <= m.known_rounds
            <= m.successful_rounds
            or not 0 <= m.identified_scopes <= m.all_scopes
            for m in periods
        ):
            raise ValueError("Invalid monthly counts or period")
        for field in (
            "participations",
            "wins",
            "losses",
            "pending",
            "unknown",
            "notices",
            "opened",
            "completed",
            "successful",
            "duration_n",
            "backlog",
            "duration_total",
            "priced_scopes",
            "award_vnd",
            "successful_rounds",
            "known_rounds",
            "baseline_vnd",
            "matched_award_vnd",
            "comparable_rounds",
        ):
            values = [m[field] for m in periods]
            if None in values or sum(values) != r[field]:
                raise ValueError(
                    f"Monthly reconciliation failed for {field} in {r.observation_year}"
                )
        if (
            sum(m.all_scopes for m in periods) != r.awarded_scopes
            or r.all_scopes != r.awarded_scopes
            or sum(m.identified_scopes for m in periods) != r.identified_scopes
            or any(
                m.plans is None or m.plans <= 0 or not 0 <= m.priced_plans <= m.plans
                for m in periods
            )
        ):
            raise ValueError("Invalid plan or recipient coverage")
        if (
            r.active_n != r.bidders
            or r.first_seen + r.returning_bidders + r.reactivated != r.bidders
            or r.once_n + r.two_five_n + r.six_ten_n + r.frequent_n != r.bidders
            or sum(c.active_in_cohort for c in groups) != r.bidders
            or sizes[r.observation_year] != r.first_seen
            or any(
                not 0 <= c.active_in_cohort <= c.cohort_size
                or c.cohort_size != sizes[c.first_year]
                or (c.first_year == c.observation_year and c.active_in_cohort != c.cohort_size)
                for c in groups
            )
        ):
            raise ValueError("Bidder history does not reconcile")
        for item in [r, *periods]:
            if item.identified_scopes and not (
                0 < item.hhi <= 10000.000001 and 0 < item.cr10_pct <= 100
            ):
                raise ValueError("Invalid concentration index")


def _checked_rows(frames: dict[str, DataFrame], years: tuple[int, ...]):
    if (
        not years
        or len(set(years)) != len(years)
        or set(frames) != {COUNTRY, LOCAL, MONTHLY, COHORT}
    ):
        raise ValueError("Require complete annual and provincial inputs")
    rows = {k: v.limit(len(years) * 34 + 1).collect() for k, v in frames.items()}
    pins = {(r.release_id, r.as_of, r.nso_release_id) for batch in rows.values() for r in batch}
    if (
        len(pins) != 1
        or not all(next(iter(pins)))
        or next(iter(pins))[1] < period_end(max(years))
        or (YTD.year in years and next(iter(pins))[1] != YTD)
    ):
        raise ValueError("Incomplete or mixed annual release")
    if YTD.year in years:
        for level, indicators in (
            (COUNTRY, ("public_investment_billion_vnd", "investment_gdp_pct", "icor")),
            (LOCAL, ("grdp_growth_pct", "unemployment_pct")),
        ):
            for row in rows[level]:
                if row.observation_year == YTD.year and any(row[k] is not None for k in indicators):
                    raise ValueError("Unreviewed NSO values in YTD procurement period")
    for key, codes in [(COUNTRY, {"VN"}), (LOCAL, {"GEO_VN34_" + k for k in VN34})]:
        expected = {(y, c) for y in years for c in codes}
        if (
            len(rows[key]) != len(expected)
            or {(r.observation_year, r.geography_key) for r in rows[key]} != expected
        ):
            raise ValueError(f"Incomplete or duplicate {key}")
    for r in rows[COUNTRY]:
        local = [v for v in rows[LOCAL] if v.observation_year == r.observation_year]
        if (
            not r.notices
            or not r.bidders
            or not r.participations
            or r.participations != r.wins + r.losses + r.pending + r.unknown
            or not 0 <= r.successful <= r.completed <= r.opened <= r.notices
            or any(v.boundary_version != "VN_34" or not v.province for v in local)
            or not 0 <= r.attributed_vnd <= r.award_vnd
            or sum(v.award_vnd or 0 for v in local) != r.attributed_vnd
            or sum(v.notice_location_lots for v in local) != r.notice_location_lots
            or sum(v.notice_location_vnd or 0 for v in local) != r.notice_location_vnd
        ):
            raise ValueError("Annual serving reconciliation failed")
    _check_periods(rows, years)
    return rows


def publish_annual(
    spark: SparkSession,
    engine: Engine,
    frames: dict[str, DataFrame],
    *,
    namespace: str,
    years: tuple[int, ...],
    silver_snapshots: dict[str, int],
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
    before_publish: Callable[[], None] | None = None,
) -> GoldRelease:
    """Compare complete small aggregates, replace only changed years, publish all pins together."""
    green = (catalog, namespace, silver_namespace) == ("gold", "mart", "vneps")
    owner = "procurement.serving" if green else "procurement.shadow"
    if (
        (not green and not namespace.startswith("shadow_"))
        or not silver_snapshots
        or any(v <= 0 for v in silver_snapshots.values())
    ):
        raise ValueError("Require a reviewed namespace and pinned Silver inputs")
    prefix = f"{identifier(catalog)}.{identifier(namespace)}"
    started = monotonic()
    receipts = GoldWatermarkStore(engine)
    releases = GoldReleaseStore(engine)
    receipts.ensure_schema()
    releases.ensure_schema()
    old = releases.active(namespace)
    if old and not old.refs_retained(spark, catalog):
        raise ValueError("Missing retained release")
    rows = _checked_rows(frames, years)
    payload = {
        name: sorted(
            (r.asDict() for r in batch),
            key=lambda r: (
                r["observation_year"],
                r.get("geography_key", r.get("month_no", r.get("first_year"))),
            ),
        )
        for name, batch in rows.items()
    }
    fingerprint = hashlib.sha256(
        json.dumps(
            [silver_snapshots, payload], sort_keys=True, default=str, allow_nan=False
        ).encode()
    ).hexdigest()
    if old and old.fingerprint == fingerprint:
        if before_publish is not None:
            before_publish()
        return old
    run = "v4_" + uuid4().hex
    if not old:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {prefix}")
    snapshots = {}
    for name, batch in rows.items():
        table = f"{prefix}.{name}"
        ref = f"{namespace}.{name}"
        cols = frames[name].columns

        def read(sid, table=table, cols=cols):
            return spark.read.option("snapshot-id", str(sid)).table(table).select(*cols).collect()

        frame = spark.createDataFrame(batch, frames[name].schema)
        if old or spark.catalog.tableExists(table):
            if old:
                sid = old.snapshots[ref]
            else:
                # Retry a first publish interrupted before PostgreSQL committed the pointer.
                if (
                    spark.sql(f"SHOW TBLPROPERTIES {table} ('{owner}')").collect()[0][-1]
                    != "v4_annual"
                ):
                    raise ValueError("Refusing to adopt an unrelated table")
                sid = spark.sql(
                    f"SELECT snapshot_id FROM {table}.refs WHERE name='main'"
                ).collect()[0][0]
            previous = read(sid)
            if {r.observation_year for r in previous} - set(years):
                raise ValueError("Refusing to truncate annual coverage")
            changed = [
                y
                for y in years
                if {tuple(r) for r in batch if r.observation_year == y}
                != {tuple(r) for r in previous if r.observation_year == y}
            ]
            if not changed:
                snapshots[ref] = sid
                continue
            spark.sql(f"ALTER TABLE {table} CREATE BRANCH {run} AS OF VERSION {int(sid)}")
            frame.where(F.col("observation_year").isin(changed)).writeTo(
                f"{table}.branch_{run}"
            ).overwritePartitions()
        else:
            frame.writeTo(table).using("iceberg").tableProperty(owner, "v4_annual").partitionedBy(
                "observation_year"
            ).create()
            spark.sql(f"ALTER TABLE {table} CREATE BRANCH {run}")
        sid = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='{run}'").collect()[0][0]
        actual = read(sid)
        if len(actual) != len(batch) or set(actual) != set(batch):
            raise ValueError(f"Incremental output differs from full input for {name}")
        snapshots[ref] = sid
    receipts.record_run(
        run_id=run,
        gold_namespace=namespace,
        core_namespace=None,
        silver_namespace=silver_namespace,
        mode="incremental",
        event_start=date(min(years), 1, 1),
        event_end=period_end(max(years)),
        observation_day=rows[COUNTRY][0].as_of,
        status="RUNNING",
        silver_snapshots={**silver_snapshots},
    )
    release = GoldRelease(run, snapshots, fingerprint=fingerprint)
    try:
        if before_publish is not None:
            before_publish()
        releases.publish(
            namespace,
            release,
            expected=old,
            table_counts={n: len(b) for n, b in rows.items()},
            wall_s=monotonic() - started,
        )
    except Exception as exc:
        try:
            receipts.fail_if_running(namespace, run, type(exc).__name__)
        except Exception as cleanup_error:
            exc.add_note(f"Check receipt {run} after recovery ({type(cleanup_error).__name__})")
        raise
    current = releases.active(namespace)
    if not current or current.run_id != run:
        raise RuntimeError("Serving pointer changed after publish")
    return current
