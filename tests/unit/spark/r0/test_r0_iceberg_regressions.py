"""R0 correctness baselines using temporary Hadoop Iceberg and synthetic data."""

from __future__ import annotations

import os
from collections import Counter
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
from pyspark.sql import functions as F

from procurement.bronze.hashing import calculate_content_hash
from procurement.gold import runner as gold_runner
from procurement.gold.quality import run_gold_quality_gate
from procurement.gold.schema import CORE_MERGE_KEYS, GOLD_CORE_CONTRACTS, GOLD_MART_CONTRACTS
from procurement.gold.source import (
    SILVER_INPUT_TABLES,
    load_silver_incremental_deltas,
    load_silver_views,
    read_silver_snapshot_ids,
)
from procurement.silver import runner as silver_runner
from procurement.silver.bronze_reader import BronzeInputError, read_checked_bronze
from procurement.silver.control.manifest import BronzeDayManifest, BronzeFileSpec
from procurement.silver.control.planner import PlannedBatch, plan_batches
from procurement.silver.control.receipts import SKIPPED_EMPTY, ReceiptStore, SilverReceipt
from procurement.silver.resources.registry import SPARK_RESOURCES
from procurement.silver.runner import _run_one_batch
from procurement.spark.config import SparkSilverSettings
from procurement.spark.iceberg_writer import (
    ensure_namespace_and_tables,
    merge_into_table,
    publish_wap_branch,
    stage_to_wap_branch,
)
from procurement.spark.table_contract import (
    TableContractError,
    TableSpec,
    prepare_tables,
    validate_table,
)
from procurement.watcher.observation_replay import _read_pinned
from procurement.watcher.observations import OBSERVATIONS, append_observations, latest_observations

pytestmark = pytest.mark.integration
CATALOG = "r0_local"
DAY = date(2025, 6, 20)
OTHER_DAY = date(2025, 6, 21)


class BaselineMismatch(AssertionError):
    """Only the expected contract violation may count as a baseline XFAIL."""


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    jar = os.environ.get("R0_ICEBERG_JAR")
    if not jar:
        pytest.skip("Set R0_ICEBERG_JAR to the Spark 4.0 Iceberg runtime 1.10.0 JAR")
    if not Path(jar).is_file():
        pytest.fail("R0_ICEBERG_JAR does not point to an existing file")
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("r0-warehouse")
    session = (
        SparkSession.builder.appName("procurement-r0-regression")
        .master("local[2]")
        .config("spark.jars", jar)
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse.as_uri())
        .config("spark.wap.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


def _rows(spark, table):
    return Counter(tuple(row) for row in spark.table(table).collect())


def test_opening_observations_keep_changes_on_vietnam_crawl_date(spark):
    scope = {"catalog": CATALOG, "namespace": "opening_observations"}
    target = f"{CATALOG}.{scope['namespace']}.{OBSERVATIONS.name}"
    technical = '{"bid_open_technical":{"state":"published"}}'
    financial = (
        '{"bid_open_technical":{"state":"published"},"bid_open_financial":{"state":"published"}}'
    )

    def capture(day, payload, run, *, hour=18):
        return (
            "TBMT-1",
            None,
            datetime(2025, 6, day, hour, tzinfo=UTC),
            date(2025, 6, 1),
            f"commit-{run}",
            run,
            calculate_content_hash(payload),
            payload,
        )

    schema = (
        "source_id STRING, source_version STRING, ingested_at TIMESTAMP, source_date DATE, "
        "source_commit_id STRING, run_id STRING, content_hash STRING, payload STRING"
    )
    first = [capture(7, technical, "r1"), capture(8, technical, "r2"), capture(9, financial, "r3")]
    captures = spark.createDataFrame(first, schema)
    assert append_observations(spark, captures, **scope) == 2
    observed = spark.table(target)
    assert [
        (row.crawl_date, row.notice_public_date, row.payload)
        for row in observed.orderBy("observed_at").collect()
    ] == [
        (date(2025, 6, 8), date(2025, 6, 1), technical),
        (date(2025, 6, 10), date(2025, 6, 1), financial),
    ]
    physical_days = spark.sql(f"SELECT partition.crawl_date FROM {target}.partitions").collect()
    assert {row[0] for row in physical_days} == {date(2025, 6, 8), date(2025, 6, 10)}
    assert latest_observations(observed).select("payload").first()[0] == financial

    main_before = spark.sql(f"SELECT snapshot_id FROM {target}.refs WHERE name='main'").first()
    assert append_observations(spark, captures, **scope) == 0
    assert (
        spark.sql(f"SELECT snapshot_id FROM {target}.refs WHERE name='main'").first() == main_before
    )
    with pytest.raises(ValueError, match="same identity and timestamp"):
        append_observations(
            spark, spark.createDataFrame([capture(7, financial, "conflict")], schema), **scope
        )
    with pytest.raises(ValueError, match="Late opening change"):
        append_observations(
            spark, spark.createDataFrame([capture(8, financial, "late", hour=19)], schema), **scope
        )
    assert (
        spark.sql(f"SELECT snapshot_id FROM {target}.refs WHERE name='main'").first() == main_before
    )

    reverted = spark.createDataFrame([capture(11, technical, "r4")], schema)
    assert append_observations(spark, reverted, **scope) == 1
    assert append_observations(spark, reverted, **scope) == 0
    assert spark.table(target).count() == 3
    assert latest_observations(spark.table(target)).select("payload").first()[0] == technical


def test_opening_replay_rejects_file_counts_and_notice_date_mismatch(spark, tmp_path):
    folder = tmp_path / "input"
    (
        spark.createDataFrame(
            [("{}", "TBMT-1", None, DAY, "run", datetime(2025, 7, 1, tzinfo=UTC), "hash")],
            "payload STRING, source_id STRING, source_version STRING, source_date DATE, "
            "run_id STRING, ingested_at TIMESTAMP, content_hash STRING",
        )
        .coalesce(1)
        .write.parquet(str(folder))
    )
    uri = next(folder.glob("part-*.parquet")).as_uri()
    with pytest.raises(ValueError, match="rows do not match the pinned file inventory"):
        _read_pinned(spark, {uri: ("commit", DAY, 2, None)})
    with pytest.raises(ValueError, match="different notice date"):
        _read_pinned(spark, {uri: ("commit", OTHER_DAY, 1, None)})


def test_silver_registry_ddls_bootstrap_on_iceberg(spark):
    namespace = "silver_contracts"
    ddls = {}
    specs = {}
    for spec in SPARK_RESOURCES.values():
        for table, ddl in spec.iceberg_ddls.items():
            assert ddls.setdefault(table, ddl) == ddl
        for table in spec.table_specs:
            assert specs.setdefault(table.name, table) == table
    assert len(ddls) == 21
    for _ in range(2):
        prepare_tables(spark, catalog=CATALOG, namespace=namespace, specs=tuple(specs.values()))
    assert {
        table.name
        for table in spark.catalog.listTables(f"{CATALOG}.{namespace}")
        if not table.isTemporary
    } == ddls.keys()
    for name in ddls:
        ddl = spark.sql(f"SHOW CREATE TABLE {CATALOG}.{namespace}.{name}").first()[0].lower()
        assert "months(source_date)" in ddl.replace("`", "")
        assert "'write.wap.enabled' = 'true'" in ddl


def test_khlcnt_rejects_drift_before_bootstrap_or_batch(spark, monkeypatch):
    namespace = "silver_drift"
    spec = SPARK_RESOURCES["khlcnt"]
    package = next(table for table in spec.table_specs if table.name == "package_revision")
    prepare_tables(
        spark,
        catalog=CATALOG,
        namespace=namespace,
        specs=(replace(package, partitions=()),),
    )
    engine = Mock()
    receipts = Mock()
    run_batch = Mock()
    manifest = BronzeDayManifest(
        "khlcnt",
        DAY,
        "commit",
        "attempt",
        1,
        (BronzeFileSpec("khlcnt_plan_detail", "bucket", "input.parquet", 1, None),),
    )
    monkeypatch.setattr(silver_runner, "_create_pg_engine", Mock(return_value=engine))
    monkeypatch.setattr(silver_runner, "ReceiptStore", Mock(return_value=receipts))
    monkeypatch.setattr(
        silver_runner, "resolve_bronze_manifests", Mock(return_value={DAY: manifest})
    )
    receipts.list_processed.return_value = {}
    monkeypatch.setattr(silver_runner, "_run_one_batch", run_batch)

    with pytest.raises(TableContractError, match="package_revision.*partition expected"):
        silver_runner.run_spark_silver(
            "khlcnt",
            DAY,
            DAY,
            spark=spark,
            settings=SparkSilverSettings(
                app_database_url="postgresql://unused@localhost/unused",
                iceberg_catalog_name=CATALOG,
                iceberg_namespace=namespace,
            ),
        )
    assert not spark.catalog.tableExists(f"{CATALOG}.{namespace}.plan_revision")
    run_batch.assert_not_called()
    receipts.upsert_many.assert_not_called()
    engine.dispose.assert_called_once()


def test_nullable_schema_migration_is_explicit_and_preserves_field_id(spark):
    namespace = "silver_migration"
    spec = TableSpec("sample", "source_date DATE NOT NULL, value STRING")
    updated = replace(spec, columns_ddl=spec.columns_ddl + ", note STRING")
    name = f"{CATALOG}.{namespace}.{spec.name}"

    def field_ids():
        iceberg = spark.sparkContext._jvm.org.apache.iceberg
        table = iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
        return [field.fieldId() for field in table.schema().columns()]

    prepare_tables(spark, catalog=CATALOG, namespace=namespace, specs=(spec,))
    original_ids = field_ids()
    with pytest.raises(TableContractError, match="schema expected"):
        prepare_tables(spark, catalog=CATALOG, namespace=namespace, specs=(updated,))
    assert field_ids() == original_ids
    spark.sql(f"ALTER TABLE {name} ADD COLUMN note STRING")
    for _ in range(2):
        prepare_tables(spark, catalog=CATALOG, namespace=namespace, specs=(updated,))
    assert field_ids()[:-1] == original_ids


def test_gold_contract_pilot_preserves_merge_monthly_replace_and_dimension(spark):
    scope = {"catalog": CATALOG, "namespace": "gold_contract_pilot"}
    core = GOLD_CORE_CONTRACTS["fact_award"]
    daily = GOLD_MART_CONTRACTS["fact_award_daily"]
    dim = GOLD_MART_CONTRACTS["dim_date"]
    for _ in range(2):
        prepare_tables(spark, **scope, specs=(core, daily, dim))
    prefix = f"{CATALOG}.{scope['namespace']}"
    award = f"{prefix}.{core.name}"
    award_schema = spark.table(award).schema
    spark.createDataFrame(
        [{"award_business_key": "award", "award_amount": Decimal(100)}], award_schema
    ).writeTo(award).append()
    updated = spark.createDataFrame(
        [{"award_business_key": "award", "award_amount": Decimal(80)}], award_schema
    )
    merge_into_table(
        spark, full_name=award, source_df=updated, merge_keys=CORE_MERGE_KEYS[core.name]
    )
    assert spark.table(award).select("award_amount").first()[0] == 80

    mart = f"{prefix}.{daily.name}"
    mart_schema = spark.table(mart).schema
    spark.createDataFrame(
        [
            {"group_key": "jun", "report_date": date(2025, 6, 1), "award_amount_sum": Decimal(100)},
            {"group_key": "jul", "report_date": date(2025, 7, 1), "award_amount_sum": Decimal(50)},
        ],
        mart_schema,
    ).writeTo(mart).append()
    month = spark.createDataFrame(
        [{"group_key": "jun", "report_date": date(2025, 6, 1), "award_amount_sum": Decimal(80)}],
        mart_schema,
    )
    month.writeTo(mart).overwrite(
        F.expr("report_date >= DATE '2025-06-01' AND report_date < DATE '2025-07-01'")
    )
    assert {
        tuple(row) for row in spark.table(mart).select("group_key", "award_amount_sum").collect()
    } == {("jun", Decimal(80)), ("jul", Decimal(50))}
    validate_table(spark, **scope, spec=dim)


def test_gold_mart_drift_blocks_core_bootstrap_and_reports_property(spark):
    mart_namespace = "gold_contract_drift"
    core_namespace = "blocked_gold_core"
    mart = GOLD_MART_CONTRACTS["fact_award_daily"]
    wrong = replace(mart, properties=(("write.wap.enabled", "false"), *mart.properties[1:]))
    prepare_tables(spark, catalog=CATALOG, namespace=mart_namespace, specs=(wrong,))
    with pytest.raises(TableContractError, match=r"fact_award_daily.*write.wap.enabled"):
        gold_runner._prepare_gold_outputs(
            spark,
            catalog=CATALOG,
            core_namespace=core_namespace,
            gold_namespace=mart_namespace,
            bootstrap=True,
        )
    assert not spark.catalog.tableExists(f"{CATALOG}.{core_namespace}.fact_award")


def test_full_gold_rebuild_matches_legacy_contract_for_pinned_silver_inputs(spark, monkeypatch):
    from tests.unit.spark.gold.test_phase3b_savings_duration_competition import (
        _register_full_silver_fixtures,
    )
    from tests.validation.gold_r1_shadow import legacy_bootstrap

    _register_full_silver_fixtures(spark)
    spark.sql(f"CREATE NAMESPACE {CATALOG}.rebuild_input")
    for name in SILVER_INPUT_TABLES:
        (
            spark.table(f"silver_{name}")
            .writeTo(f"{CATALOG}.rebuild_input.{name}")
            .using("iceberg")
            .tableProperty("format-version", "2")
            .create()
        )
    source = {"catalog": CATALOG, "silver_namespace": "rebuild_input"}
    snapshots = read_silver_snapshot_ids(spark, **source)
    assert all(snapshot is not None for snapshot in snapshots.values())

    # Exercise the production Spark runner against a temporary catalog. Keep PostgreSQL out
    # of this fixture and check the snapshots it would record on the control-plane boundary.
    store = Mock()
    monkeypatch.setattr(gold_runner, "_create_pg_engine", Mock())
    monkeypatch.setattr(gold_runner, "GoldWatermarkStore", Mock(return_value=store))
    settings = SparkSilverSettings(
        app_database_url="postgresql://unused@localhost/unused", iceberg_catalog_name=CATALOG
    )
    results = []
    shared_bootstrap = gold_runner._prepare_gold_outputs
    for label, prepare in (("legacy", legacy_bootstrap), ("shared", shared_bootstrap)):
        core_namespace, mart_namespace = f"test_{label}_core", f"test_{label}_mart"
        with monkeypatch.context() as swap:
            swap.setattr(gold_runner, "_prepare_gold_outputs", prepare)
            summary = gold_runner.run_spark_gold_rebuild(
                event_start=date(2025, 1, 1),
                event_end=date(2025, 12, 31),
                observation_day=date(2025, 12, 31),
                silver_namespace="rebuild_input",
                core_namespace=core_namespace,
                gold_namespace=mart_namespace,
                spark=spark,
                settings=settings,
            )
        assert summary["status"] == "PUBLISHED"
        assert store.record_run.call_args.kwargs["silver_snapshots"] == snapshots
        assert read_silver_snapshot_ids(spark, **source) == snapshots

        facts = spark.table(f"{CATALOG}.{core_namespace}.fact_savings")
        amount = (
            facts.where("package_key = 'PKG:pkg1'")
            .select("descriptive_difference_amount", "contract_saving_amount")
            .collect()
        )
        assert [tuple(row) for row in amount] == [(Decimal(50000000), Decimal(100000000))]

        results.append(
            {
                table: Counter(
                    tuple(row)
                    for row in spark.table(f"{CATALOG}.{namespace}.{table}")
                    .drop("release_id")
                    .collect()
                )
                for namespace, tables in (
                    (core_namespace, GOLD_CORE_CONTRACTS),
                    (mart_namespace, GOLD_MART_CONTRACTS),
                )
                for table in tables
            }
        )
    assert len(results[0]) == 27
    assert results[0] == results[1]


def test_pinned_empty_silver_input_stays_empty_after_first_append(spark):
    spark.sql(f"CREATE NAMESPACE {CATALOG}.empty_gold_input")
    table = f"{CATALOG}.empty_gold_input.award_lot"
    spark.sql(f"CREATE TABLE {table} (award_lot_id STRING) USING iceberg")
    source = {"catalog": CATALOG, "silver_namespace": "empty_gold_input", "tables": ("award_lot",)}
    snapshots = read_silver_snapshot_ids(spark, **source)
    assert snapshots == {"award_lot": None}
    spark.sql(f"INSERT INTO {table} VALUES ('first-lot')")

    pinned = load_silver_views(spark, **source, snapshot_ids=snapshots)
    assert pinned["award_lot"].count() == 0
    assert spark.table(table).count() == 1


def test_silver_incremental_scan_refuses_delete_history(spark):
    ns = "gold_append_history"
    table = f"{CATALOG}.{ns}.sample"
    spark.sql(f"CREATE NAMESPACE {CATALOG}.{ns}")
    spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    source = {"catalog": CATALOG, "silver_namespace": ns, "tables": ("sample",)}
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    prior = read_silver_snapshot_ids(spark, **source)
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    appended = read_silver_snapshot_ids(spark, **source)
    assert _rows(spark, table) == Counter({(1,): 1, (2,): 1})
    delta = load_silver_incremental_deltas(spark, **source, from_snapshots=prior, to_snapshots=appended)
    assert [row.id for row in delta["sample"].collect()] == [2]

    spark.sql(f"DELETE FROM {table} WHERE id = 1")
    deleted = read_silver_snapshot_ids(spark, **source)
    spark.sql(f"INSERT INTO {table} VALUES (3)")
    latest = read_silver_snapshot_ids(spark, **source)
    for end in (deleted, latest):
        with pytest.raises(ValueError, match="no verified append-only history"):
            load_silver_incremental_deltas(spark, **source, from_snapshots=prior, to_snapshots=end)


def test_gold_reconciles_same_grain_and_currency_before_publish(spark):
    ns = "gold_currency_gate"
    prepare_tables(spark, catalog=CATALOG, namespace=ns, specs=tuple(GOLD_MART_CONTRACTS.values()))
    for table, amounts in (
        ("fact_award_daily", {"VND": 100, "USD": 30}),
        ("fact_supplier_daily", {"VND": 90, "USD": 40}),
    ):
        name = f"{CATALOG}.{ns}.{table}"
        rows = [
            {
                "group_key": currency,
                "report_date": DAY,
                "geography_key": "geo",
                "sector_key": "sector",
                "currency_key": currency,
                "award_scope_count": 1,
                "effective_award_scope_count": 1,
                "eligible_amount_count": 1,
                "award_amount_sum": Decimal(amount),
            }
            for currency, amount in amounts.items()
        ]
        spark.createDataFrame(rows, spark.table(name).schema).writeTo(name).append()

    gate = run_gold_quality_gate(spark, catalog=CATALOG, namespace=ns)
    assert not gate.passed
    assert (gate.award_amount_sum, gate.supplier_amount_sum) == (Decimal(100), Decimal(90))
    assert gate.failures == ["Award/supplier reconciliation failed for 2 date/geography/sector/currency groups"]


def test_g01_award_revision_and_removed_lot_match_rebuild(spark, monkeypatch):
    from tests.unit.spark.gold.test_phase3b_savings_duration_competition import (
        _register_full_silver_fixtures,
    )

    _register_full_silver_fixtures(spark)
    source = {"catalog": CATALOG, "silver_namespace": "g01_input"}
    prefix = f"{CATALOG}.g01_input"
    spark.sql(f"CREATE NAMESPACE {prefix}")
    for name in SILVER_INPUT_TABLES:
        df = spark.table(f"silver_{name}")
        if name == "award_lot":
            df = df.withColumn(
                "winning_price",
                F.when(F.col("award_lot_id") == "lot_2a", 60_000_000)
                .when(F.col("award_lot_id") == "lot_2b", 40_000_000)
                .otherwise(F.col("winning_price"))
                .cast("decimal(38,6)"),
            )
        df.writeTo(f"{prefix}.{name}").using("iceberg").tableProperty("format-version", "2").create()

    store = Mock()
    monkeypatch.setattr(gold_runner, "_create_pg_engine", Mock())
    monkeypatch.setattr(gold_runner, "GoldWatermarkStore", Mock(return_value=store))
    run = {
        "event_start": date(2025, 1, 1),
        "event_end": date(2025, 12, 31),
        "observation_day": date(2025, 12, 31),
        "silver_namespace": "g01_input",
        "core_namespace": "g01_core",
        "gold_namespace": "g01_mart",
        "spark": spark,
        "settings": SparkSilverSettings(
            app_database_url="postgresql://unused@localhost/unused", iceberg_catalog_name=CATALOG
        ),
    }
    assert gold_runner.run_spark_gold_rebuild(**run)["status"] == "PUBLISHED"
    prior = read_silver_snapshot_ids(spark, **source)
    store.get_latest_published_watermarks.return_value = {"silver_snapshots": prior}

    def awards():
        return Counter(
            tuple(row)
            for row in spark.table(f"{CATALOG}.g01_core.fact_award")
            .where("package_key = 'PKG:pkg2'")
            .select("award_business_key", "award_published_date_key", "award_amount")
            .collect()
        )

    assert awards() == Counter({
        ("AWARD:rev_r2:LOT:lot_2a", date(2025, 6, 26), Decimal(60_000_000)): 1,
        ("AWARD:rev_r2:LOT:lot_2b", date(2025, 6, 26), Decimal(40_000_000)): 1,
    })
    correction_day = date(2025, 7, 1)
    revised_amount = F.lit(80_000_000).cast("decimal(38,6)")
    spark.table(f"{prefix}.result_revision").where("revision_id = 'rev_r2'").withColumns({
        "revision_id": F.lit("rev_r2_corrected"),
        "result_version": F.lit("01"),
        "source_date": F.lit(correction_day),
        "public_date": F.lit(correction_day),
        "total_winning_price": revised_amount,
    }).writeTo(f"{prefix}.result_revision").append()
    spark.table(f"{prefix}.award_lot").where("award_lot_id = 'lot_2a'").withColumns({
        "revision_id": F.lit("rev_r2_corrected"),
        "award_lot_id": F.lit("lot_2a_corrected"),
        "winning_price": revised_amount,
    }).writeTo(f"{prefix}.award_lot").append()
    spark.table(f"{prefix}.award_contractor").where("award_contractor_id = 'ac2'").withColumns({
        "revision_id": F.lit("rev_r2_corrected"),
        "award_lot_id": F.lit("lot_2a_corrected"),
        "award_contractor_id": F.lit("ac2_corrected"),
        "awarded_price": revised_amount,
    }).writeTo(f"{prefix}.award_contractor").append()

    current = read_silver_snapshot_ids(spark, **source)
    result = gold_runner.run_spark_gold_incremental(**run)
    assert (result["status"], result["mode"]) == ("PUBLISHED", "rebuild")
    assert store.record_run.call_args.kwargs["silver_snapshots"] == current
    assert awards() == Counter({
        ("AWARD:rev_r2_corrected:LOT:lot_2a_corrected", correction_day, Decimal(80_000_000)): 1,
    })

    expected_daily = Counter({
        (date(2025, 6, 25), 1, Decimal(950_000_000)): 1,
        (correction_day, 1, Decimal(80_000_000)): 1,
    })
    assert Counter(
        tuple(row)
        for row in spark.table(f"{CATALOG}.g01_mart.fact_award_daily")
        .select("report_date", "award_scope_count", "award_amount_sum")
        .collect()
    ) == expected_daily

    fresh_run = {**run, "core_namespace": "g01_fresh_core", "gold_namespace": "g01_fresh_mart"}
    assert gold_runner.run_spark_gold_rebuild(**fresh_run, silver_snapshots=current)["status"] == "PUBLISHED"
    for suffix, tables in (("core", GOLD_CORE_CONTRACTS), ("mart", GOLD_MART_CONTRACTS)):
        for name in tables:
            assert Counter(
                tuple(row)
                for row in spark.table(f"{CATALOG}.g01_{suffix}.{name}").drop("release_id").collect()
            ) == Counter(
                tuple(row)
                for row in spark.table(f"{CATALOG}.g01_fresh_{suffix}.{name}").drop("release_id").collect()
            ), name

    store.get_latest_published_watermarks.return_value = {"silver_snapshots": current}
    assert gold_runner.run_spark_gold_incremental(**run)["status"] == "NO_OP"


class LocalBronzeFile(BronzeFileSpec):
    @property
    def s3a_uri(self) -> str:
        return Path(self.object_key).as_uri()


def _write_project_file(spark, path, day, title, *, repeats=1):
    schema = (
        "payload STRING, source_id STRING, source_version STRING, source_date DATE, "
        "run_id STRING, ingested_at TIMESTAMP, content_hash STRING"
    )
    payload = f'{{"projectDTO":{{"id":"project-{day}","name":"{title}","provCode":"01"}}}}'
    rows = [
        (payload, "source", "1", day, "run", datetime(2025, 6, 23, tzinfo=UTC), title)
    ] * repeats
    spark.createDataFrame(rows, schema).coalesce(1).write.parquet(str(path))
    return LocalBronzeFile(
        "project_detail", "local", str(next(path.glob("part-*.parquet"))), repeats, None
    )


def test_s01_empty_refresh_preserves_old_rows_in_mixed_batch(spark, tmp_path):
    namespace = "s01"
    spec = SPARK_RESOURCES["project"]
    scope = {"catalog": CATALOG, "namespace": namespace}
    settings = SparkSilverSettings(
        app_database_url="postgresql://unused@localhost/unused",
        iceberg_catalog_name=CATALOG,
        iceberg_namespace=namespace,
    )
    receipts = Mock(spec=ReceiptStore)
    prepare_tables(spark, **scope, specs=spec.table_specs)
    for label, day in [("first", DAY), ("second", OTHER_DAY)]:
        file = _write_project_file(spark, tmp_path / label, day, "old")
        populated = PlannedBatch(
            label,
            str(day),
            "project",
            spec.transform_version,
            (BronzeDayManifest("project", day, label, label, 1, (file,)),),
        )
        assert (
            _run_one_batch(spark, settings=settings, receipts=receipts, batch=populated).status
            == "PUBLISHED"
        )
    spark.sql(
        f"INSERT INTO {CATALOG}.{namespace}.silver_dq_issues VALUES "
        f"('issue', 'project', 'project_revision', 'revision', DATE '{DAY}', 'field', 'code', 'warn', NULL)"
    )
    spark.sql(
        f"INSERT INTO {CATALOG}.{namespace}.silver_quarantine VALUES "
        f"('quarantine', 'project', 'project_detail', DATE '{DAY}', NULL, NULL, NULL, 'reason', NULL)"
    )
    preserved = {
        table.name: Counter(
            tuple(row)
            for row in spark.table(f"{CATALOG}.{namespace}.{table.name}")
            .where(F.col("source_date") == F.lit(DAY))
            .collect()
        )
        for table in spec.table_specs
    }
    assert preserved["project_revision"] and preserved["project_location"]
    assert preserved["silver_dq_issues"] and preserved["silver_quarantine"]
    previous = SilverReceipt(
        "project",
        DAY,
        namespace,
        "first",
        spec.transform_version,
        "first",
        "PUBLISHED",
        {"project_revision": 123},
        {},
    )
    empty = BronzeDayManifest("project", DAY, "committed-empty", "attempt", 0, ())
    updated = _write_project_file(spark, tmp_path / "refresh", OTHER_DAY, "new", repeats=2)
    new_day = BronzeDayManifest("project", OTHER_DAY, "new-commit", "attempt2", 2, (updated,))
    batch = PlannedBatch("mixed", "2025-06", "project", spec.transform_version, (empty, new_day))
    receipts.reset_mock()
    result = _run_one_batch(
        spark, settings=settings, receipts=receipts, batch=batch, prior_receipts={DAY: previous}
    )
    assert result.status == "PUBLISHED"
    last = {r.source_date: r for call in receipts.upsert_many.call_args_list for r in call.args[0]}
    assert last[DAY].status == SKIPPED_EMPTY
    assert last[DAY].metrics["previous_publication"]["commit_id"] == "first"
    assert last[OTHER_DAY].metrics["deduplicated_valid_rows"] == 1
    actual = {
        name: Counter(
            tuple(row)
            for row in spark.table(f"{CATALOG}.{namespace}.{name}")
            .where(F.col("source_date") == F.lit(DAY))
            .collect()
        )
        for name in preserved
    }
    assert actual == preserved
    assert (
        spark.table(f"{CATALOG}.{namespace}.project_revision")
        .where(F.col("source_date") == F.lit(OTHER_DAY))
        .select("title")
        .first()[0]
        == "new"
    )

    empty_batch = replace(batch, days=(empty,))
    before = spark.sql(
        f"SELECT snapshot_id FROM {CATALOG}.{namespace}.project_revision.refs WHERE name='main'"
    ).first()
    assert (
        _run_one_batch(spark, settings=settings, receipts=receipts, batch=empty_batch).status
        == "NO_OP"
    )
    assert (
        spark.sql(
            f"SELECT snapshot_id FROM {CATALOG}.{namespace}.project_revision.refs WHERE name='main'"
        ).first()
        == before
    )
    batches, missing = plan_batches(
        resource="project",
        transform_version=spec.transform_version,
        manifests={DAY: empty, OTHER_DAY: new_day},
        published_receipts=last,
        start_date=DAY,
        end_date=OTHER_DAY,
    )
    assert not batches and not missing


def test_s03_rejects_wrong_file_counts_dates_and_missing_columns(spark, tmp_path):
    file = _write_project_file(spark, tmp_path / "rows", DAY, "old")
    for day, rows in ((DAY, 2), (OTHER_DAY, 1)):
        with pytest.raises(BronzeInputError, match="row counts or source dates mismatch"):
            read_checked_bronze(spark, {"project_detail": {file.s3a_uri: (day, rows)}})
    invalid = tmp_path / "bad_schema"
    spark.read.parquet(file.s3a_uri).drop("payload").write.parquet(str(invalid))
    uri = next(invalid.glob("part-*.parquet")).as_uri()
    with pytest.raises(BronzeInputError, match="Missing required Bronze columns.*payload"):
        read_checked_bronze(spark, {"project_detail": {uri: (DAY, 1)}})


class InjectedPublicationFailure(RuntimeError):
    pass


@pytest.mark.xfail(
    strict=True, raises=BaselineMismatch, reason="O01 a crash leaves mixed main refs"
)
def test_o01_interrupted_publish_never_exposes_mixed_release(spark):
    namespace = "o01"
    names = ["parent", "child"]
    ensure_namespace_and_tables(
        spark,
        catalog=CATALOG,
        namespace=namespace,
        table_ddls={name: "source_date DATE, release_no INT" for name in names},
    )
    for name in names:
        spark.createDataFrame([(DAY, 1)], "source_date DATE, release_no INT").writeTo(
            f"{CATALOG}.{namespace}.{name}"
        ).append()
    stage_to_wap_branch(
        spark,
        catalog=CATALOG,
        namespace=namespace,
        branch_name="candidate",
        tables_df={
            name: spark.createDataFrame([(DAY, 2)], "source_date DATE, release_no INT")
            for name in names
        },
        target_dates=[DAY],
        resource="project",
    )

    def fail_second_fast_forward(statement):
        if f"fast_forward('{namespace}.child'" in statement:
            raise InjectedPublicationFailure("second table before fast-forward")
        return spark.sql(statement)

    writer = Mock(wraps=spark)
    writer.sql.side_effect = fail_second_fast_forward
    with pytest.raises(InjectedPublicationFailure):
        publish_wap_branch(
            writer, catalog=CATALOG, namespace=namespace, branch_name="candidate", table_names=names
        )
    # The current consumers query main. A release-aware reader can replace this read in R3.
    reader = spark.newSession()
    visible = tuple(_rows(reader, f"{CATALOG}.{namespace}.{name}") for name in names)
    if visible not in ((Counter({(DAY, 1): 1}),) * 2, (Counter({(DAY, 2): 1}),) * 2):
        raise BaselineMismatch(f"Consumer sees mixed main state: {visible}")


def test_layered_revision_guard_preserves_contract_days_and_rejects_fanout(spark, monkeypatch, tmp_path):
    from procurement.silver.control import release

    spark.conf.set("spark.sql.catalog.silver", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.silver.type", "hadoop")
    spark.conf.set("spark.sql.catalog.silver.warehouse", tmp_path.as_uri())
    spark.sql("CREATE NAMESPACE silver.shadow_keys")
    for resource in ("contract_performance", "project"):
        spec = release.SPARK_RESOURCES[resource]
        pins = {}
        for table, _ in spec.primary_tables:
            name = f"silver.shadow_keys.{table}"
            spark.sql(f"""CREATE TABLE {name} USING iceberg AS
                SELECT * FROM VALUES ('rev',DATE '2025-01-01'),('rev',DATE '2025-01-02')
                AS t(revision_id,source_date)""")
            pins[table] = spark.sql(f"SELECT snapshot_id FROM {name}.refs WHERE name='main'").first()[0]
        with monkeypatch.context() as patch:
            patch.setattr(release, "SPARK_RESOURCES", {resource: spec})
            if resource=="contract_performance":
                release.check_revision_keys(spark,"shadow_keys",pins)
                spark.sql(f"INSERT INTO {name} VALUES ('rev',DATE '2025-01-01')")
                pins[table] = spark.sql(f"SELECT snapshot_id FROM {name}.refs WHERE name='main'").first()[0]
            with pytest.raises(ValueError,match="Ambiguous Silver revision"):
                release.check_revision_keys(spark,"shadow_keys",pins)
