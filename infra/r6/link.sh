#!/usr/bin/env bash
# Dedicated bridge. Do not expose the green DB or S3 to Superset.
set -euo pipefail
net=procurement-v4-bi
trino=$(docker compose -f infra/r5-shadow/compose.yaml --env-file data/r5-final/keys.env ps -q trino)
superset=$(docker compose ps -q superset)
[[ -n "$trino" && -n "$superset" ]]
if ! docker network inspect "$net" >/dev/null 2>&1; then
    docker network create --internal "$net" >/dev/null
fi
[[ $(docker network inspect -f '{{.Internal}}' "$net") == true ]]
attached() {
    docker network inspect -f '{{range $id, $c := .Containers}}{{println $id}}{{end}}' "$net" | grep -Fxq "$1"
}
attached "$trino" || docker network connect --alias procurement-green-trino "$net" "$trino"
attached "$superset" || docker network connect "$net" "$superset"
docker compose exec -T superset python -c 'import urllib.request,json; print(json.load(urllib.request.urlopen("http://procurement-green-trino:8080/v1/info",timeout=5))["nodeVersion"])'
