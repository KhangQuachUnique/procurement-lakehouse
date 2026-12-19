#!/usr/bin/env bash
set -euo pipefail
umask 077
mode=${1:?expected draft, verify or hold}
case "$mode" in
    draft|verify|hold|activate-verified) ;;
    *) exit 2 ;;
esac
if [[ "$mode" == hold ]]; then
    tag=${2:?provide the release id to unpublish}
elif [[ "$mode" == verify && -f data/r6/serving.json ]]; then
    tag=$(.venv/bin/python -c 'import json; print(json.load(open("data/r6/serving.json"))["release"])')
else
    read -r tag bundle < <(.venv/bin/python - <<'PY'
import json,re
from pathlib import Path
root=Path("data/r6")
g=json.loads((root/"gold.json").read_text())
v=json.loads((root/"compare.json").read_text())
if (v["release"]!=g["release"] or not re.fullmatch("[0-9a-f]{64}-[0-9a-f]{64}.zip",g["bundle"])
    or sorted(v["results"].values())!=[[4,0,0],[10,0,0],[46,0,0],[136,0,0]]):
    raise ValueError("Unverified release")
print(g["release"],g["bundle"])
PY
)
fi
[[ "$tag" =~ ^v4_[0-9a-f]{32}$ ]]
inspect_dashboard() {
    docker compose exec -T superset python - "$1" "$tag" < infra/r6/bi.py
}
if [[ "$mode" == draft ]]; then
    if inspect_dashboard exists | grep -Fx 'EXISTS 0'; then
        docker compose exec -T superset sh -c 'umask 077; cat > "$1"' sh "/tmp/$tag.zip" < "data/r6/bundles/$bundle"
        docker compose exec -T superset sh -c 'superset import-dashboards -p "$1" -u "$SUPERSET_ADMIN_USER"' sh "/tmp/$tag.zip"
    fi
    mode=verify
fi
if [[ "$mode" == activate-verified ]]; then
    [[ "$tag" == "$2" ]]
    mode=publish
fi
inspect_dashboard "$mode"
