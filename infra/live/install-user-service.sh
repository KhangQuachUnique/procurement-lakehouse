#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
umask 077
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
mkdir -p "$unit_dir"
unit="$unit_dir/procurement-dagster.service"
if [[ -f "$unit" ]] && ! grep -Fqx "WorkingDirectory=$PWD" "$unit"; then
    echo "Existing service is managed by another checkout" >&2
    exit 1
fi
cat > "$unit" <<EOF
[Unit]
Description=Procurement Lakehouse Dagster (loopback)

[Service]
Type=simple
WorkingDirectory=$PWD
ExecStart="$PWD/infra/live/run.sh" dagster dev --host 127.0.0.1 --port 3000 -m procurement.orchestration.definitions
Restart=on-failure
RestartSec=15
KillSignal=SIGINT
TimeoutStopSec=120
UMask=0077

[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now procurement-dagster.service
