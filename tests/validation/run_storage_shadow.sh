set -euo pipefail
net="procurement-storage-$(cat /proc/sys/kernel/random/uuid)"
store="$net-store"
db="$net-db"
trino="$net-trino"
cleanup() {
    docker rm -f -v "$trino" "$store" "$db" >/dev/null 2>&1 || true
    docker network rm "$net" >/dev/null 2>&1 || true

}
trap cleanup EXIT
docker network create "$net" >/dev/null
docker run -d --name "$store" --network "$net" --network-alias object-storage \
    -e AWS_ACCESS_KEY_ID=shadow -e AWS_SECRET_ACCESS_KEY=shadow-example-only \
    -e S3_BUCKET=bronze -p 127.0.0.1::8181 -p 127.0.0.1::8333 \
    chrislusf/seaweedfs:4.46 mini -dir=/data -tableBucket=silver,gold >/dev/null
docker run -d --name "$db" --network "$net" --network-alias shadow-postgres -e POSTGRES_PASSWORD=shadow-example-only \
    -p 127.0.0.1::5432 postgres:17 >/dev/null
docker run -d --name "$trino" --network "$net" --network-alias trino -p 127.0.0.1::8080 \
    --entrypoint /bin/bash --mount "type=bind,src=$PWD/infra/trino/entrypoint.sh,dst=/opt/entrypoint.sh,readonly" \
    -e LAYERED_STORAGE=true -e OBJECT_STORAGE_ACCESS_KEY=shadow -e OBJECT_STORAGE_SECRET_KEY=shadow-example-only \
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
export PYSPARK_SUBMIT_ARGS="--jars $jars_dir/org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar,$jars_dir/org.apache.iceberg_iceberg-aws-bundle-1.10.0.jar,$jars_dir/org.apache.hadoop_hadoop-aws-3.4.1.jar,$jars_dir/software.amazon.awssdk_bundle-2.24.6.jar pyspark-shell"
docker exec "$db" createdb -U postgres storage_shadow
export O01_DATABASE_URL="${O01_DATABASE_URL%/*}/storage_shadow"
docker compose exec -T app-postgres sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc --schema=bronze_meta' |
    docker exec -i "$db" pg_restore -U postgres -d storage_shadow --no-owner --no-acl --single-transaction --exit-on-error
if [[ -n "${R58_K3S_HOST:-}" ]]; then
    export SPARK_LOCAL_IP="$R58_K3S_HOST"
    export PYSPARK_SUBMIT_ARGS="--conf spark.cores.max=2 $PYSPARK_SUBMIT_ARGS"
fi
.venv/bin/python -u tests/validation/storage_shadow.py
