"""Exercise the annual shadow from pinned reductions through Iceberg and Trino."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import patch
from urllib.parse import urlparse

from pyspark.sql import functions as F
from sqlalchemy import text
from sqlalchemy.engine import make_url

from procurement.bi.superset_v4 import export_preview, export_v4
from procurement.gold.annual_v4 import OUTPUTS, build_annual_frames
from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.control.v4_backup import backup_serving, restore_frames
from procurement.gold.core.economy import economic_indicators
from procurement.gold.marts.serving_v4 import COUNTRY, LOCAL, publish_annual
from procurement.gold.marts.trends_v4 import MONTHLY
from procurement.silver.nso.release import create_release
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from tests.validation.gold_o01_shadow import trino_query


def main():
    database, rest, s3, trino = [
        os.environ["O01_" + key]
        for key in ("DATABASE_URL", "ICEBERG_URI", "S3_ENDPOINT", "TRINO_URI")
    ]
    if {make_url(database).host, *(urlparse(u).hostname for u in (rest, s3, trino))} != {
        "127.0.0.1"
    }:
        raise ValueError("Use disposable loopback services only")
    root = Path(os.environ["ANNUAL_INPUTS"])
    output = Path(os.environ["O01_BUNDLE_DIR"])
    settings = SparkSilverSettings(
        app_database_url=database,
        iceberg_catalog_uri=rest,
        s3_endpoint=s3,
        s3_access_key=os.environ["O01_S3_ACCESS_KEY"],
        s3_secret_key=os.environ["O01_S3_SECRET_KEY"],
        spark_master="local[2]",
        spark_driver_memory="2g",
        spark_shuffle_partitions=4,
        spark_use_bundled_jars=True,
    )
    spark = build_spark_session(settings)
    engine = _create_pg_engine(database)
    ns = "shadow_v4"
    store = GoldReleaseStore(engine)

    def read(name):
        return spark.read.parquet((root / name).as_uri())

    try:
        with TemporaryDirectory() as archive:
            manifest = create_release(
                spark,
                Path(os.environ["NSO_DATASETS_ZIP"]),
                Path(archive),
                catalog="lake",
                namespace="shadow_v4_nso",
                anchor=Path(os.environ["NSO_ANCHOR_CSV"]),
            )
            facts = economic_indicators(
                spark, Path(archive), str(manifest["release"])
            ).localCheckpoint(eager=True)
        ytd = os.getenv("V4_YTD") == "1"
        years = (2023, 2024, 2025, 2026) if ytd else (2023, 2024, 2025)
        inputs = {name: read(name) for outputs in OUTPUTS.values() for name in outputs}
        frames = {
            name: frame.localCheckpoint(eager=True)
            for name, frame in build_annual_frames(inputs, facts, years).items()
        }
        baseline = json.loads(Path("docs/refactor/runtime/r4_vn34_2020.json").read_text())
        final = json.loads(Path("docs/refactor/runtime/r5_vn34.json").read_text())
        pins = {
            **baseline["rounds"],
            **final["awards"],
            "plan_revision": json.loads(
                Path("docs/refactor/runtime/r4_dashboard_marts.json").read_text()
            )["snapshots"]["plan_revision"],
        }
        if ytd:
            assert (
                frames[LOCAL]
                .where(
                    "observation_year=2026 AND (grdp_growth_pct IS NOT NULL OR unemployment_pct IS NOT NULL)"
                )
                .count()
                == 0
            )
            current = frames[COUNTRY].where("observation_year=2026").first()
            assert current is not None
            assert current.public_investment_billion_vnd is None and current.publication_days == 304
            print("YTD_OK", current.award_vnd, current.active_yoy, flush=True)
        for r in [] if ytd else frames[COUNTRY].collect():
            assert str(r.award_vnd) == final["annual"][str(r.observation_year)]["award_vnd"]

        def publish(selected):
            return publish_annual(
                spark,
                engine,
                {
                    name: df.where(df.observation_year.isin(*selected))
                    for name, df in frames.items()
                },
                namespace=ns,
                years=selected,
                silver_snapshots=pins,
            )

        old = publish(years[:2])
        export_v4(output / "old.zip", old, ns, default_year=2024)
        real_publish = GoldReleaseStore.publish
        for after_commit in (False, True):

            def interrupt(self, namespace, release, *, after_commit=after_commit, **kwargs):
                if after_commit:
                    real_publish(self, namespace, release, **kwargs)
                raise ConnectionError("Injected publication interruption")

            with patch.object(
                GoldReleaseStore, "publish", autospec=True, side_effect=interrupt
            ) as fault:
                try:
                    publish(years)
                except ConnectionError as exc:
                    assert str(exc) == "Injected publication interruption"
                else:
                    raise AssertionError("Missing publication interruption")
                run_id = fault.call_args.args[2].run_id
            with engine.connect() as conn:
                status = conn.scalar(
                    text("SELECT status FROM gold_spark_meta.runs WHERE run_id=:run"),
                    {"run": run_id},
                )
            if after_commit:
                assert status == "PUBLISHED"
                current = store.active(ns)
                assert current and current.run_id == run_id
            else:
                assert status == "FAILED" and store.active(ns) == old

        new = store.active(ns)
        assert new and publish(years) == new
        print("FAULT_OK pre-commit FAILED, post-commit PUBLISHED, retry NO_OP", flush=True)

        def count(release):
            rel = release.trino_relation("lake", ns, LOCAL)
            return trino_query(trino, f"SELECT count(*) FROM {rel}")[0][0]

        assert count(old) == 68 and count(new) == 34 * len(years)
        store.rollback(spark, catalog="lake", namespace=ns, target=old.run_id, expected=new)
        restored = store.active(ns)
        assert restored and count(restored) == 68
        store.rollback(spark, catalog="lake", namespace=ns, target=new.run_id, expected=restored)
        active = store.active(ns)
        assert active and active.run_id == new.run_id
        # A controlled correction on an isolated copy of a real monthly aggregate.
        # Simulate a withdrawn plan and a revised price. Never write to Silver.
        original = frames[MONTHLY]
        target = (F.col("observation_year") == years[-1]) & (F.col("month_no") == 1)
        frames[MONTHLY] = (
            original.withColumn(
                "plans", F.when(target, F.col("plans") - 1).otherwise(F.col("plans"))
            )
            .withColumn(
                "priced_plans",
                F.when(target, F.col("priced_plans") - 1).otherwise(F.col("priced_plans")),
            )
            .withColumn(
                "planned_vnd",
                F.when(target, F.col("planned_vnd") - 1)
                .otherwise(F.col("planned_vnd"))
                .cast(original.schema["planned_vnd"].dataType),
            )
        )
        frames[MONTHLY] = frames[MONTHLY].withColumn(
            "plans_yoy",
            F.when(
                target,
                F.col("plans_yoy")
                - 100.0
                / F.lit(
                    original.where(f"observation_year={years[-1] - 1} AND month_no=1")
                    .collect()[0]
                    .plans
                ),
            ).otherwise(F.col("plans_yoy")),
        )
        if ytd:
            from procurement.gold.marts.trends_v4 import with_ytd

            frames[MONTHLY] = with_ytd(frames[MONTHLY])
        corrected = publish(years)
        assert {k for k in corrected.snapshots if corrected.snapshots[k] != new.snapshots[k]} == {
            ns + "." + MONTHLY
        }
        frames[MONTHLY] = original.where(~target)
        try:
            publish(years)
        except ValueError as exc:
            assert "month" in str(exc)
        else:
            raise AssertionError("Incomplete refresh accepted")
        assert store.active(ns) == corrected
        store.rollback(spark, catalog="lake", namespace=ns, target=new.run_id, expected=corrected)
        frames[MONTHLY] = original
        backup = output / "backup.zip"
        backup_serving(spark, new, ns, backup)
        started = monotonic()
        restored_frames = restore_frames(spark, backup, years)
        for name, frame in frames.items():
            assert sorted(frame.collect()) == sorted(
                restored_frames[name].select(*frame.columns).collect()
            )
        print(
            "RESTORE_OK four tables, corrected month, partial refresh blocked, rollback", flush=True
        )
        if ytd:
            restored_ns = "shadow_v4_restored"
            recovered = publish_annual(
                spark,
                engine,
                restored_frames,
                namespace=restored_ns,
                years=years,
                silver_snapshots=pins,
            )
            assert recovered.fingerprint == new.fingerprint
            for name, frame in frames.items():
                source = new.trino_relation("lake", ns, name)
                replica = recovered.trino_relation("lake", restored_ns, name)
                for left, right in [(source, replica), (replica, source)]:
                    assert trino_query(
                        trino,
                        f"SELECT count(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})",
                    ) == [[0]]
            print("RECOVERY_OK", restored_ns, round(monotonic() - started, 2), flush=True)
        export_v4(output / "new.zip", new, ns, default_year=years[-1])
        for key, df in frames.items():
            (output / (key + ".json")).write_text(
                json.dumps([r.asDict() for r in df.collect()], default=str, ensure_ascii=False)
            )
        export_preview(output, output / "preview.zip")
        print("V4_OK", old.snapshots, new.snapshots, f"NO_OP, rollback 68 -> {34 * len(years)}")
    finally:
        spark.stop()
        engine.dispose()


if __name__ == "__main__":
    main()
