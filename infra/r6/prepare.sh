#!/usr/bin/env bash
# Back up the blue deployment before preparing an isolated green metadata database.
set -euo pipefail
umask 077
dir=data/r6
mkdir -p "$dir"
green() {
    docker compose -f infra/r5-shadow/compose.yaml --env-file data/r5-final/keys.env exec -T db "$@"
}
for name in app superset; do
    if [[ ! -f "$dir/$name.dump" ]]; then
        docker compose exec -T app-postgres sh -c 'pg_dump -Fc -U "$POSTGRES_USER" -d "${1:-$POSTGRES_DB}"' sh "$([[ $name == superset ]] && echo superset || true)" > "$dir/$name.partial"
        green pg_restore --list < "$dir/$name.partial" >/dev/null
        mv "$dir/$name.partial" "$dir/$name.dump"
    fi
done
if [[ -z $(green psql -U postgres -Atc "select 1 from pg_database where datname='procurement_green'") ]]; then
    green createdb -U postgres procurement_green
fi
if [[ -z $(green psql -U postgres -d procurement_green -Atc "select to_regclass('bronze_meta.partitions')") ]]; then
    green pg_dump -U postgres -d r5_shadow -Fc --schema=bronze_meta |
        green pg_restore -U postgres -d procurement_green --no-owner --no-acl --single-transaction --exit-on-error
fi
green psql -U postgres -d procurement_green -Atc "select count(*) from bronze_meta.partitions"
