"""Read pinned R0 snapshots. Write only small annual aggregates under a private scratch path."""

import argparse
import json
from datetime import date
from pathlib import Path

from procurement.gold.annual_v4 import PLAN_INPUTS, run_awards, run_rounds
from procurement.gold.core.result_v4 import RESULT_INPUTS
from procurement.gold.core.selection_v4 import INPUTS
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session

RELEASE = "r4-annual-r0-2024"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("awards", "rounds", "locations", "dashboard", "plans"))
    parser.add_argument("target", type=Path)
    parser.add_argument("--boundary", choices=("VN_34", "VN_63"), default="VN_63")
    parser.add_argument("--through", type=int, choices=(2024, 2025, 2026), default=2024)
    args = parser.parse_args()
    end = date(2026, 10, 31) if args.through == 2026 else date(args.through, 12, 31)
    boundary = args.boundary
    release = RELEASE if boundary == "VN_63" else RELEASE + "-vn34"
    release = release.replace("2024", str(args.through))
    if boundary == "VN_34" and args.through >= 2025:
        release += "-notice-v1"
    if args.through == 2026:
        if boundary != "VN_34":
            raise ValueError("Require VN_34 for 2026 YTD")
        release += "-october"
    target = args.target.resolve()
    if not target.is_relative_to("/tmp") or not target.is_dir():
        raise ValueError("Use a fresh temporary directory under /tmp")
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    names = RESULT_INPUTS if args.mode == "awards" else INPUTS
    if args.mode == "plans":
        names = PLAN_INPUTS
    if args.mode == "locations":
        if boundary != "VN_34":
            raise ValueError("Use VN_34 for the location audit")
        names = RESULT_INPUTS
    refs = {k: int(catalog["tables"]["silver_spark"][k]["current-snapshot-id"]) for k in names}
    print(json.dumps({args.mode: refs}))
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 64})
    spark = build_spark_session(settings)
    spark.conf.set("spark.sql.maxPlanStringLength", 65536)
    try:
        if args.mode in ("awards", "locations"):
            run_awards(
                spark,
                settings.iceberg_catalog_name,
                refs,
                target,
                boundary,
                release,
                end,
                args.mode,
                args.through >= 2025 or args.mode == "locations",
            )
        else:
            run_rounds(
                spark,
                settings.iceberg_catalog_name,
                refs,
                target,
                boundary,
                release,
                end,
                args.mode,
            )
        print("completed", args.mode)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
