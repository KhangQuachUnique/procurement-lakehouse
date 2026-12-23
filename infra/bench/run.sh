#!/usr/bin/env bash
# infra/bench/run.sh <1|2> <từ ngày> <đến ngày> <thư mục kết quả>
# Dựng kho, database và cụm Spark tạm, chạy một lượt rồi xóa sạch. Bronze thật chỉ được đọc.
set -euo pipefail
cd "$(dirname "$0")/../.."
workers=$1 first=$2 last=$3 out=$4
nodes=(cachyos admin-pc)
host=$(tailscale ip -4)
work=$(mktemp -d /var/tmp/spark-bench.XXXXXX)
chmod 700 "$work"
mkdir -p "$out" "$work/events" "$work/conf" "$work/tmp"
env_value() { .venv/bin/python -c "import sys;from dotenv import dotenv_values;print(dotenv_values('.env')[sys.argv[1]])" "$1"; }
sampler="" forward=""
cleanup() {
    [ -n "$sampler" ] && kill "$sampler" 2>/dev/null || true
    [ -n "$forward" ] && kill "$forward" 2>/dev/null || true
    kubectl -n spark-bench get pods -o wide > "$out/pods.txt" 2>/dev/null || true
    kubectl delete namespace spark-bench --ignore-not-found --wait=true --timeout=90s >/dev/null 2>&1 || true
    docker rm -f -v spark-bench-store spark-bench-db >/dev/null 2>&1 || true
    cp "$work"/report.json "$work"/sample.csv "$out"/ 2>/dev/null || true
    cp -r "$work/events" "$out"/ 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT
key=bench$RANDOM secret=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
docker run -d --name spark-bench-store -e AWS_ACCESS_KEY_ID=$key -e AWS_SECRET_ACCESS_KEY=$secret -e S3_BUCKET=unused \
    -p "$host:39333:8333" -p 127.0.0.1:39181:8181 chrislusf/seaweedfs:4.46 mini -dir=/data -tableBucket=silver,gold >/dev/null
docker run -d --name spark-bench-db -e POSTGRES_PASSWORD=$secret -e POSTGRES_DB=bench -p 127.0.0.1:39432:5432 postgres:17 >/dev/null
for _ in $(seq 60); do
    curl -fsS http://127.0.0.1:39181/v1/config >/dev/null 2>&1 && docker exec spark-bench-db pg_isready -h 127.0.0.1 -U postgres -d bench >/dev/null 2>&1 && break
    sleep 1
done
docker compose exec -T metadata pg_dump -U postgres -d procurement_green -Fc --schema=bronze_meta |
    docker exec -i spark-bench-db pg_restore -U postgres -d bench --no-owner --no-acl --exit-on-error
# Bronze thật chỉ nghe ở loopback. Mở tạm trên địa chỉ Tailscale trong lúc đo.
socat "TCP-LISTEN:38334,bind=$host,fork,reuseaddr" TCP:127.0.0.1:38333 2>/dev/null & forward=$!
umask 077
cat > "$work/conf/spark-defaults.conf" <<CONF
spark.hadoop.fs.s3a.bucket.bronze.endpoint http://$host:38334
spark.hadoop.fs.s3a.bucket.bronze.access.key $(env_value OBJECT_STORAGE_ACCESS_KEY)
spark.hadoop.fs.s3a.bucket.bronze.secret.key $(env_value OBJECT_STORAGE_SECRET_KEY)
spark.eventLog.enabled true
spark.eventLog.dir file://$work/events
CONF
{
    workers_yaml=""
    for node in "${nodes[@]:0:$workers}"; do workers_yaml+="$(sed "s/NODE/$node/g" infra/bench/worker.yaml)"$'\n'; done
    sed '/^WORKERS$/d' infra/bench/k3s.yaml
    printf '%s' "$workers_yaml"
} | sed "s/MASTER_NODE/${nodes[0]}/;s/MASTER_IP/$host/g" | kubectl apply -f - >/dev/null
for _ in $(seq 90); do
    alive=$(curl -s --noproxy '*' -m 2 "http://$host:8180/json/" | .venv/bin/python -c "import json,sys;print(sum(w['state']=='ALIVE' for w in json.load(sys.stdin)['workers']))" 2>/dev/null || echo 0)
    [ "$alive" = "$workers" ] && break
    sleep 2
done
[ "$alive" = "$workers" ] || { kubectl -n spark-bench get pods -o wide; exit 1; }
(
    echo "time,ram_available_mb,swap_used_mb,store_mb,disk_free_mb"
    while sleep 15; do
        echo "$(date +%s),$(free -m | awk 'NR==2{a=$7} NR==3{print a","$3}'),$(docker exec spark-bench-store du -sm /data | cut -f1),$(df --output=avail -m "$work" | tail -1 | tr -d ' ')"
    done
) > "$work/sample.csv" 2>/dev/null & sampler=$!
export BENCH_DIR=$work BENCH_LIVE_DIR=$PWD/data/r6 BENCH_HOST=$host BENCH_STORE=http://$host:39333 BENCH_CATALOG=http://127.0.0.1:39181
export BENCH_KEY=$key BENCH_SECRET=$secret BENCH_DB=postgresql://postgres:$secret@127.0.0.1:39432/bench BENCH_PYTHON=$PWD/data/k3s/python314.tar.gz
export SPARK_CONF_DIR=$work/conf SPARK_LOCAL_DIR=$work/tmp SPARK_LOCAL_DIRS=$work/tmp PYTHONPATH=${BENCH_SRC:-src}:.
.venv/bin/python -u infra/bench/backfill.py "$workers" "$first" "$last" > "$out/run.log" 2>&1 || { grep -aE "Error|Exception|SystemExit|Require|Wrong" "$out/run.log" | tail -5; exit 1; }
grep -aoE "PASS .*" "$out/run.log"
