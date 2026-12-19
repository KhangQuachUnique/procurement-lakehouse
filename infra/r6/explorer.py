"""Package the explorer for the currently served release. No lakehouse writes."""

import json
from pathlib import Path

from procurement.bi import superset_dashboard as ui
from procurement.bi.market_explorer import build_files
from procurement.gold.control.releases import GoldRelease


def package():
    root = Path("data/r6")
    serving = json.loads((root / "serving.json").read_text())
    release = GoldRelease(serving["release"], serving["pins"])
    for key in ("gold", "compare", "recovery"):
        if json.loads((root / f"{key}.json").read_text())["release"] != release.run_id:
            raise ValueError(f"Stale {key} release")
    path = root / "bundles" / f"history-{release.run_id}.zip"
    ui._write_bundle(path, build_files(release))
    print(release.run_id, path)


if __name__ == "__main__":
    package()
