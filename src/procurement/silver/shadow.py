"""Single-writer replay of a complete, explicitly pinned VNEPS shadow scope."""

from collections.abc import Iterable

from procurement.common.sql import identifier
from procurement.silver.control import BronzeDayManifest, ReceiptStore, plan_batches
from procurement.silver.control.release import publish
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES
from procurement.silver.runner import _run_one_batch
from procurement.spark.table_contract import prepare_tables


def replay_scope(spark, engine, cfg, manifests: Iterable[BronzeDayManifest]) -> tuple[str, int]:
    """Use the same daily boundaries on backfill and retry. Release only after every resource."""
    ns = identifier(cfg.iceberg_namespace)
    if (
        not ns.startswith("shadow_")
        or cfg.iceberg_catalog_name != "silver"
        or cfg.s3_bucket != "bronze"
    ):
        raise ValueError("Expected isolated Bronze and Silver with a shadow namespace")
    resources = {**SPARK_RESOURCES, "contractor_result": CONTRACTOR_RESULT_V2_SHADOW}
    scope = {spec.bronze_resource: {} for spec in resources.values()}
    for m in manifests:
        if m.resource not in scope or m.source_date in scope[m.resource]:
            raise ValueError("Unknown or repeated Bronze partition")
        if any(f.bucket != "bronze" or not f.object_key.startswith("vneps/") for f in m.files):
            raise ValueError("Expected layered Bronze input")
        scope[m.resource][m.source_date] = m
    if not all(scope.values()):
        raise ValueError("Missing required VNEPS resource")
    receipts = ReceiptStore(engine)
    receipts.ensure_schema()
    commits = {}
    written = 0
    for spec in resources.values():
        days = scope[spec.bronze_resource]
        prepare_tables(spark, catalog="silver", namespace=ns, specs=spec.table_specs)
        prior = receipts.list_processed(ns, spec.name, min(days), max(days))
        for day, m in sorted(days.items()):
            commits[f"{spec.name}/{day}"] = m.commit_id
            batches, missing = plan_batches(
                resource=spec.name,
                transform_version=spec.transform_version,
                manifests={day: m},
                start_date=day,
                end_date=day,
                published_receipts=prior,
                mode="daily",
            )
            if missing:
                raise ValueError(f"Missing input for {spec.name}/{day}")
            for batch in batches:
                result = _run_one_batch(
                    spark, settings=cfg, receipts=receipts, batch=batch, prior_receipts=prior
                )
                if result.status not in {"PUBLISHED", "NO_OP"}:
                    raise RuntimeError(result.error or "Failed Silver batch")
                written += result.raw_input_rows
    return publish(spark, engine, ns, commits), written
