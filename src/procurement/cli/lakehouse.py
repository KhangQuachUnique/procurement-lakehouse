"""Operations for the live checkout. Jobs share their definitions with the Dagster UI."""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

HELP = """lakehouse <lệnh>    hoặc    infra/live/run.sh <lệnh>

  ingest --help            Nạp Bronze theo nguồn và ngày, hỗ trợ --dry-run
  watch status             Xem trạng thái theo dõi mở thầu
  watch seed|check|both    Chạy job theo dõi mở thầu của Dagster
  run                      Đồng bộ Silver → Gold và tạo gói Superset
  verify                   Kiểm tra release, chỉ đọc dữ liệu nghiệp vụ
  dagster <tham số>        Dùng Dagster trong môi trường đang vận hành
  compare | backup         Đối soát hoặc sao lưu bản Gold
  activate                 Kích hoạt bản Superset tham chiếu đã kiểm tra

Xem trước backfill
  lakehouse ingest --resource all --start-date 2026-10-01 --end-date 2026-10-31 --dry-run --json
"""
JOBS = {"run": "sync_silver_gold", "verify": "verify_release", "watch": "bid_opening_watcher_job"}


def configure_spark():
    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-21-openjdk")
    jars = Path.home() / ".ivy2.5.2" / "jars"
    paths = [
        jars / name
        for name in (
            "org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar",
            "org.apache.iceberg_iceberg-aws-bundle-1.10.0.jar",
            "org.apache.hadoop_hadoop-aws-3.4.1.jar",
            "software.amazon.awssdk_bundle-2.24.6.jar",
        )
    ]
    if not all(p.is_file() for p in paths):
        raise SystemExit("Missing bundled Spark jars")
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--jars " + ",".join(map(str, paths)) + " pyspark-shell"


def run_job(mode, args):
    from dagster import DagsterInstance

    from procurement.orchestration.definitions import defs

    config = {}
    if mode == "watch":
        config = {"ops": {"run_bid_opening_watcher": {"config": {"mode": args[0]}}}}
    job = defs.get_repository_def().get_job(JOBS[mode])
    with DagsterInstance.get() as instance:
        result = job.execute_in_process(instance=instance, run_config=config)
        print(job.name, result.run_id, "SUCCESS" if result.success else "FAILURE")
        if not result.success:
            return 1
        if mode == "run":
            print("RELEASE", result.output_for_node("build_gold_marts", "dashboard_bundle"))
    return 0


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("help", "--help", "-h"):
        print(HELP)
        return 0
    mode, *args = args
    if mode not in {*JOBS, "ingest", "dagster", "compare", "backup", "activate"}:
        raise SystemExit("Lệnh không hợp lệ. Xem lakehouse --help")
    if mode == "watch" and (len(args) != 1 or args[0] not in {"status", "seed", "check", "both"}):
        raise SystemExit("Chọn watch status, seed, check hoặc both")
    if args and mode not in ("watch", "ingest", "dagster"):
        raise SystemExit(f"{mode} không nhận tham số")

    repo = Path.cwd()
    if not (repo / "infra/live/run.sh").is_file():
        raise SystemExit("Chạy từ gốc repo hoặc dùng infra/live/run.sh")
    os.umask(0o077)
    load_dotenv(repo / ".env", override=False)
    if os.environ.get("LAYERED_STORAGE") != "true":
        raise SystemExit("Cần cấu hình LAYERED_STORAGE=true cho ba bucket")
    os.environ["PYTHONPATH"] = os.pathsep.join([str(repo / "src"), str(repo)])
    from procurement.orchestration.layered import settings

    settings()
    if mode == "ingest":
        os.execv(sys.executable, [sys.executable, "-m", "procurement.cli.ingest", *args])
    if mode == "watch" and args == ["status"]:
        from procurement.watcher.service import read_status

        print(read_status())
        return 0
    if mode in ("run", "dagster", "backup", "compare"):
        configure_spark()
    if mode == "dagster":
        home = Path(os.environ["DAGSTER_HOME"])
        home.mkdir(parents=True, exist_ok=True)
        os.chdir(home.parent)
        binary = str(Path(sys.executable).with_name("dagster"))
        os.execv(binary, [binary, *args])
    if mode in JOBS:
        return run_job(mode, args)
    os.execv(sys.executable, [sys.executable, "-u", "infra/r6/run.py", mode])


if __name__ == "__main__":
    raise SystemExit(main())
