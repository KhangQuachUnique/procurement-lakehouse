"""Launch from the repository root with the selected local three-bucket config."""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

if len(sys.argv)==1 or sys.argv[1] in ("help","-h","--help"):
    print("""infra/live/run.sh <lệnh>

  ingest --help               Nạp Bronze theo nguồn và khoảng ngày
  watch status                Đọc số liệu theo dõi mở thầu
  watch seed|check            Cập nhật danh sách hoặc kiểm tra các ngày đến hạn
  run                         Đồng bộ Silver → Gold và tạo gói Superset
  verify                      Đối chiếu release, chỉ đọc dữ liệu nghiệp vụ
  dagster <tham số>           Gọi Dagster với cấu hình đang vận hành
  compare | backup | activate Các bước phát hành có kiểm soát

Ví dụ kiểm tra trước backfill, không cào dữ liệu
  infra/live/run.sh ingest --resource all --start-date 2022-01-01 --end-date 2026-11-06 --dry-run --json
""")
    raise SystemExit(0)

repo = Path(__file__).resolve().parents[2]
os.chdir(repo)
os.umask(0o077)
load_dotenv(repo / ".env", override=False)
if os.environ.get("LAYERED_STORAGE") != "true":
    raise SystemExit("Load the live environment first")
os.environ["PYTHONPATH"] = os.pathsep.join([str(repo / "src"), str(repo)])
sys.path[:0] = [str(repo / "src"), str(repo)]
from procurement.orchestration.layered import settings

settings()
py = str(repo / ".venv/bin/python")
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
home = Path(os.environ["DAGSTER_HOME"])
home.mkdir(parents=True, exist_ok=True)
mode, *args = sys.argv[1:]
if mode == "verify":
    if args:
        raise SystemExit("verify không nhận tham số")
    mode = "dagster"
    args = ["job", "execute", "-m", "procurement.orchestration.definitions", "-j", "verify_release"]
if mode == "dagster":
    os.chdir(home.parent)
    binary = str(repo / ".venv/bin/dagster")
    os.execv(binary, [binary, *args])
if mode == "ingest":
    os.execv(py, [py, "-m", "procurement.cli.ingest", *args])
if mode == "watch":
    from procurement.storage.object_store import create_s3_filesystem
    from procurement.watcher.service import run_watch

    (action,) = args
    if action not in ("seed", "status", "check"):
        raise ValueError("Expected seed, status or check")
    print(run_watch(create_s3_filesystem(), mode=action))
else:
    os.execv(py, [py, "-u", "infra/r6/run.py", mode, *args])
