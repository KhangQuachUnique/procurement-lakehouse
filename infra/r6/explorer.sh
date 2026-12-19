#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
mode=${1:-verify}
case "$mode" in draft|publish|verify) ;; *) exit 2;; esac
read -r tag path < <(PYTHONPATH=src .venv/bin/python infra/r6/explorer.py)
[[ $tag =~ ^v4_[0-9a-f]{32}$ ]]
target="/tmp/history-$tag.zip"
container() { docker compose exec -T superset "$@"; }
container sh -c 'umask 077; cat > "$1"' sh "$target" < "$path"
inspect() { container python - "$1" "$tag" "$target" < infra/r6/check_explorer.py; }
if [[ $mode == draft ]]; then
    inspect exists | grep -Fx 'EXISTS 0'
    container sh -c 'superset import-dashboards -p "$1" -u "$SUPERSET_ADMIN_USER"' sh "$target"
    mode=verify
fi
inspect "$mode"
