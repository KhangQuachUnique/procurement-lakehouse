#!/usr/bin/env bash
# Retain the former operator command after promotion.
set -euo pipefail
exec "$(dirname "$0")/../live/run.sh" "$@"
