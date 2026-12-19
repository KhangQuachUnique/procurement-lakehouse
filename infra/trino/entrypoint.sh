#!/usr/bin/env bash
set -euo pipefail

TRINO_ETC_DIR="${TRINO_ETC_DIR:-/tmp/trino-etc}"
TRINO_DATA_DIR="${TRINO_DATA_DIR:-/tmp/trino-data}"
TRINO_JVM_XMX="${TRINO_JVM_XMX:-2G}"
TRINO_QUERY_MAX_MEMORY="${TRINO_QUERY_MAX_MEMORY:-1GB}"
TRINO_QUERY_MAX_MEMORY_PER_NODE="${TRINO_QUERY_MAX_MEMORY_PER_NODE:-768MB}"

ICEBERG_CATALOG_NAME="${ICEBERG_CATALOG_NAME:-lake}"
ICEBERG_CATALOG_URI="${ICEBERG_CATALOG_URI:-http://object-storage:8181}"
ICEBERG_WAREHOUSE="${ICEBERG_WAREHOUSE:-s3://warehouse}"

OBJECT_STORAGE_ENDPOINT="${OBJECT_STORAGE_ENDPOINT:-http://object-storage:8333}"
OBJECT_STORAGE_REGION="${OBJECT_STORAGE_REGION:-us-east-1}"
OBJECT_STORAGE_ACCESS_KEY="${OBJECT_STORAGE_ACCESS_KEY:-procurement_admin}"
OBJECT_STORAGE_SECRET_KEY="${OBJECT_STORAGE_SECRET_KEY:-change_this_to_a_long_random_password}"

mkdir -p "${TRINO_ETC_DIR}/catalog" "${TRINO_DATA_DIR}"

cat > "${TRINO_ETC_DIR}/node.properties" <<EOF
node.environment=procurement
node.id=trino-coordinator-1
node.data-dir=${TRINO_DATA_DIR}
EOF

cat > "${TRINO_ETC_DIR}/jvm.config" <<EOF
-server
-Xmx${TRINO_JVM_XMX}
-XX:InitialRAMPercentage=50
-XX:MaxRAMPercentage=80
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:+ExitOnOutOfMemoryError
-XX:-OmitStackTraceInFastThrow
-Djdk.attach.allowAttachSelf=true
-Djdk.nio.maxCachedBufferSize=2000000
EOF

cat > "${TRINO_ETC_DIR}/config.properties" <<EOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
query.max-memory=${TRINO_QUERY_MAX_MEMORY}
query.max-memory-per-node=${TRINO_QUERY_MAX_MEMORY_PER_NODE}
EOF

cat > "${TRINO_ETC_DIR}/log.properties" <<EOF
io.trino=INFO
EOF

render_catalog() {
local name="$1" warehouse="$2"
cat > "${TRINO_ETC_DIR}/catalog/${name}.properties" <<EOF
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${ICEBERG_CATALOG_URI}
iceberg.rest-catalog.warehouse=${warehouse}
iceberg.rest-catalog.security=NONE
iceberg.register-table-procedure.enabled=true
fs.native-s3.enabled=true
s3.endpoint=${OBJECT_STORAGE_ENDPOINT}
s3.path-style-access=true
s3.region=${OBJECT_STORAGE_REGION}
s3.aws-access-key=${OBJECT_STORAGE_ACCESS_KEY}
s3.aws-secret-key=${OBJECT_STORAGE_SECRET_KEY}
EOF

}
if [[ "${LAYERED_STORAGE:-false}" == true ]]; then
    if [[ "${SILVER_BUCKET:-silver}" != silver || "${GOLD_BUCKET:-gold}" != gold ]]; then
        echo "Layered storage requires silver and gold buckets" >&2
        exit 2
    fi
    render_catalog silver "s3://silver"
    render_catalog gold "s3://gold"
else
    render_catalog "$ICEBERG_CATALOG_NAME" "$ICEBERG_WAREHOUSE"
fi

if [ "${TRINO_RENDER_ONLY:-false}" = "true" ]; then
  exit 0
fi

exec /usr/lib/trino/bin/launcher run --etc-dir "${TRINO_ETC_DIR}" --data-dir "${TRINO_DATA_DIR}"
