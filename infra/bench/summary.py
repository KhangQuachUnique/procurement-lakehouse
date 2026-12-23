"""Tóm tắt nhật ký Spark của từng lượt: phân bổ việc giữa các máy, dữ liệu đọc và trao đổi."""

import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

for folder in map(Path, sys.argv[1:]):
    report = json.loads((folder / "report.json").read_text())
    hosts = defaultdict(lambda: defaultdict(float))
    for path in (folder / "events").rglob("*"):
        if not path.is_file():
            continue
        # Spark 4 nén nhật ký bằng zstd.
        read = ["zstdcat", path] if path.suffix == ".zstd" else ["cat", path]
        with subprocess.Popen(read, stdout=subprocess.PIPE, text=True) as process:
            for line in process.stdout:
                if '"SparkListenerTaskEnd"' not in line[:60]:
                    continue
                event = json.loads(line)
                m, h = event.get("Task Metrics"), hosts[event["Task Info"]["Host"]]
                h["tasks"] += 1
                h["failed"] += event["Task Info"]["Failed"]
                if m:
                    h["run_s"] += m["Executor Run Time"] / 1e3
                    h["gc_s"] += m["JVM GC Time"] / 1e3
                    h["input_mb"] += m["Input Metrics"]["Bytes Read"] / 1e6
                    h["shuffle_mb"] += m["Shuffle Write Metrics"]["Shuffle Bytes Written"] / 1e6
                    h["remote_mb"] += m["Shuffle Read Metrics"]["Remote Bytes Read"] / 1e6
    cores = 6 * report["workers"] * report["total_s"]
    print(folder.name, report["silver_s"], report.get("gold_s"), report["total_s"])
    for host, h in sorted(hosts.items()):
        print("  ", host, {k: round(v) for k, v in h.items()})
    print("   bận", round(100 * sum(h["run_s"] for h in hosts.values()) / cores), "%")
