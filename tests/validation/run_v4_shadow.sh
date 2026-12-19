set -euo pipefail
: "${ANNUAL_INPUTS:?Set ANNUAL_INPUTS}"
net="procurement-v4-$(cat /proc/sys/kernel/random/uuid)"
store="$net-store"
db="$net-db"
trino="$net-trino"
superset="$net-superset"
bundle_dir=$(mktemp -d /tmp/procurement-v4-bundles.XXXXXX)
chmod 755 "$bundle_dir"
cleanup() {
    docker rm -f -v "$superset" "$trino" "$store" "$db" >/dev/null 2>&1 || true
    docker network rm "$net" >/dev/null 2>&1 || true

}
trap cleanup EXIT
docker network create "$net" >/dev/null
docker run -d --name "$store" --network "$net" --network-alias object-storage \
    -e AWS_ACCESS_KEY_ID=shadow -e AWS_SECRET_ACCESS_KEY=shadow-example-only \
    -e S3_BUCKET=procurement-lakehouse -p 127.0.0.1::8181 -p 127.0.0.1::8333 \
    chrislusf/seaweedfs:4.46 mini -dir=/data -tableBucket=warehouse >/dev/null
docker run -d --name "$db" --network "$net" --network-alias shadow-postgres -e POSTGRES_PASSWORD=shadow-example-only \
    -p 127.0.0.1::5432 postgres:17 >/dev/null
docker run -d --name "$trino" --network "$net" --network-alias trino -p 127.0.0.1::8080 \
    --entrypoint /bin/bash --mount "type=bind,src=$PWD/infra/trino/entrypoint.sh,dst=/opt/entrypoint.sh,readonly" \
    -e OBJECT_STORAGE_ACCESS_KEY=shadow -e OBJECT_STORAGE_SECRET_KEY=shadow-example-only \
    trinodb/trino:476 /opt/entrypoint.sh >/dev/null
port() {
    docker port "$1" "$2/tcp" | awk -F: 'NR == 1 {print $NF}'
}
export O01_ICEBERG_URI="http://127.0.0.1:$(port "$store" 8181)"
export O01_S3_ENDPOINT="http://127.0.0.1:$(port "$store" 8333)"
export O01_TRINO_URI="http://127.0.0.1:$(port "$trino" 8080)"
export O01_DATABASE_URL="postgresql://postgres:shadow-example-only@127.0.0.1:$(port "$db" 5432)/postgres"
export O01_S3_ACCESS_KEY=shadow O01_S3_SECRET_KEY=shadow-example-only
ready() {
    docker exec "$db" pg_isready -U postgres >/dev/null 2>&1 &&
    curl -fsS "$O01_ICEBERG_URI/v1/config" >/dev/null 2>&1 &&
    curl -fsS "$O01_TRINO_URI/v1/info" | rg -q '"starting":false'
}
for attempt in $(seq 1 60); do
    if ready; then break; fi
    if [ "$attempt" -eq 60 ]; then
        docker logs --tail 30 "$store" >&2
        docker logs --tail 30 "$trino" >&2
        exit 1
    fi
    sleep 1
done
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="src:."
jars_dir=$HOME/.ivy2.5.2/jars
export PYSPARK_SUBMIT_ARGS="--jars $jars_dir/org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar,$jars_dir/org.apache.iceberg_iceberg-aws-bundle-1.10.0.jar,$jars_dir/org.apache.hadoop_hadoop-aws-3.4.1.jar pyspark-shell"
docker exec "$db" createdb -U postgres shadow_superset
export O01_BUNDLE_DIR="$bundle_dir"
echo "OUTPUT $bundle_dir"
.venv/bin/python tests/validation/gold_v4_serving.py
run_superset() {
local metadata_db="$1"
local commands="$2"
docker run --rm --name "$superset" --network "$net" \
    --entrypoint /bin/bash --mount "type=bind,src=$bundle_dir,dst=/bundles,readonly" \
    --mount "type=bind,src=$PWD/tests/validation/superset_v4_shadow.py,dst=/tmp/superset_v4_shadow.py,readonly" \
    -e V4_YTD="${V4_YTD:-0}" -e SUPERSET_POSTGRES_HOST=shadow-postgres -e SUPERSET_POSTGRES_USER=postgres \
    -e SUPERSET_POSTGRES_PASSWORD=shadow-example-only -e SUPERSET_POSTGRES_DB="$metadata_db" \
    -e SUPERSET_SECRET_KEY=shadow-example-not-a-real-secret procurement-superset:4.1.2 \
    -c "$commands"
}
run_superset shadow_superset 'set -eu
superset db upgrade
superset fab create-admin --username shadow --firstname Shadow --lastname Local --email shadow@example.invalid --password test-only
superset init
superset import-dashboards -p /bundles/old.zip -u shadow
superset import-dashboards -p /bundles/new.zip -u shadow
superset import-dashboards -p /bundles/preview.zip -u shadow
python /tmp/superset_v4_shadow.py'

if [[ "${V4_READINESS:-0}" == 1 ]]; then
    # Only databases provisioned in the UUID-scoped disposable container.
    for original in postgres shadow_superset; do
        recovery="restored_$original"
        docker exec "$db" createdb -U postgres "$recovery"
        start=$(date +%s%3N)
        docker exec "$db" pg_dump -U postgres -Fc "$original" |
            docker exec -i "$db" pg_restore --exit-on-error --single-transaction -U postgres -d "$recovery"
        echo "RESTORE_MS $original $(( $(date +%s%3N) - start ))"
        if [[ "$original" == postgres ]]; then
            relations="gold_spark_meta.runs gold_spark_meta.release_manifests gold_spark_meta.active_releases"
        else
            relations="dashboards slices tables dbs dashboard_slices sql_metrics"
        fi
        for relation in $relations; do
            digest() {
                docker exec "$db" psql -XAt -v ON_ERROR_STOP=1 -U postgres -d "$1" \
                    -c "SELECT count(*),md5(string_agg(row_to_json(t)::text, E'\\n' ORDER BY row_to_json(t)::text)) FROM $relation t"
            }
            before=$(digest "$original")
            after=$(digest "$recovery")
            [[ "$before" == "$after" && "${before%%|*}" -gt 0 ]]
            echo "METADATA_OK $relation ${before%%|*}"
        done
    done
    .venv/bin/python tests/validation/gold_v4_load.py
    run_superset restored_shadow_superset 'python /tmp/superset_v4_shadow.py'
    # Only restart the Trino container created above for this unique network.
    for trial in 1 2 3; do
        start=$(date +%s%3N)
        docker restart --time 3 "$trino" >/dev/null
        export O01_TRINO_URI="http://127.0.0.1:$(port "$trino" 8080)"
        for attempt in $(seq 1 90); do
            if ready 2>/dev/null; then break; fi
            if [[ "$attempt" == 90 ]]; then exit 1; fi
            sleep 1
        done
        echo "COLD_READY_MS $trial $(( $(date +%s%3N) - start ))"
        V4_COLD_RUN="$trial" .venv/bin/python tests/validation/gold_v4_load.py
    done
    echo "READINESS_OK"
fi
