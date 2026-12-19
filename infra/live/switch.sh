#!/usr/bin/env bash
# The two projects share volumes. Stop the old owners before starting new ones.
set -euo pipefail
cd "$(dirname "$0")/../.."
umask 077
prior() { docker compose -f infra/r5-shadow/compose.yaml --env-file data/r5-final/keys.env "$@"; }
live() { docker compose -f compose.yaml --env-file .env "$@"; }
case "${1:?expected live or previous}" in
    live)
        live config -q
        prior stop -t 60 trino storage db
        if ! live up -d --no-recreate --wait --wait-timeout 150 storage metadata trino-green; then
            bash infra/live/switch.sh previous
            exit 1
        fi
        ;;
    previous)
        systemctl --user stop procurement-dagster.service
        live stop -t 60 trino-green storage metadata
        prior start db storage trino
        for i in {1..45}; do curl -fsS http://127.0.0.1:38085/v1/info >/dev/null 2>&1 && break; sleep 2; done
        bash infra/r6/link.sh
        docker compose -f compose.legacy.yaml --env-file data/cutover/legacy.env start object-storage trino
        ;;
    *) exit 2 ;;
esac
