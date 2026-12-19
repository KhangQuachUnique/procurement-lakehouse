#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
mkdir -p "$unit_dir"
unit="$unit_dir/procurement-console.service"
if [[ -f "$unit" ]] && ! grep -Fqx "WorkingDirectory=$PWD" "$unit"; then exit 1;fi
sed "s|@ROOT@|$PWD|g" infra/live/console.service.in > "$unit"
systemctl --user daemon-reload
systemctl --user enable --now procurement-console.service
