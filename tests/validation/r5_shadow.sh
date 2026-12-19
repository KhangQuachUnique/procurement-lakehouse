#!/usr/bin/env bash
# From the repository root. The live database is used only as a pg_dump source.
set -euo pipefail
umask 077
if [[ -f data/r6/serving.json ]]; then
    echo "The live stack owns these volumes. Use docker compose up -d." >&2
    exit 1
fi
dir=data/r5-final
mkdir -p "$dir"
if [[ ! -f "$dir/keys.env" ]]; then
    (set -C; printf 'R5_STORAGE_KEY=%s\nR5_DB_KEY=%s\n' "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" > "$dir/keys.env")
fi
shadow() {
    docker compose --env-file "$dir/keys.env" -f infra/r5-shadow/compose.yaml "$@"
}
shadow up -d
for attempt in {1..60}; do
    if shadow exec -T db pg_isready -h 127.0.0.1 -U postgres -d r5_shadow >/dev/null && curl -fsS http://127.0.0.1:38181/v1/config >/dev/null; then break; fi
    sleep 1
done
exists=$(shadow exec -T db psql -U postgres -d r5_shadow -Atc "select to_regclass('bronze_meta.partitions')")
if [[ -z "$exists" ]]; then
    docker compose exec -T app-postgres sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc --schema=bronze_meta --schema=silver_spark_meta' |
        shadow exec -T db pg_restore -U postgres -d r5_shadow --no-owner --no-acl --single-transaction --exit-on-error
fi
