"""Exercise all exported chart queries on Trino without installing the preview."""

import json
from pathlib import Path
from zipfile import ZipFile

import yaml

from infra.r6.check_explorer import check_chart
from procurement.bi.market_explorer import build_files
from procurement.gold.control.releases import GoldRelease
from procurement.gold.star_serving import BI
from tests.validation.gold_o01_shadow import trino_query


def main():
    manifest = json.loads(Path(f"data/r6/{BI}.json").read_text())
    release = GoldRelease(manifest["release"], manifest["pins"])
    files = build_files(release, namespace=BI)
    path = Path("data/r6/bundles") / f"shadow-history-{release.run_id}.zip"
    with ZipFile(path) as archive:
        exported = {k.split("/", 1)[1]: archive.read(k).decode() for k in archive.namelist()}
        if len(exported) != len(archive.namelist()):
            raise ValueError("Duplicate bundle entries")
    # Superset stamps each export with the current time.
    for contents in (files, exported):
        metadata = yaml.safe_load(contents["metadata.yaml"])
        metadata.pop("timestamp")
        contents["metadata.yaml"] = yaml.safe_dump(metadata)
    if files != exported:
        raise ValueError("Superset bundle differs from the reviewed export")
    docs = [yaml.safe_load(v) for v in exported.values()]
    charts = [c for c in docs if "viz_type" in c]
    sources = {s["uuid"]: s for s in docs if "table_name" in s}
    (dash,) = (d for d in docs if "dashboard_title" in d)
    defaults = {
        f["targets"][0]["column"]["name"]: f["defaultDataMask"]["filterState"]["value"][0]
        for f in dash["metadata"]["native_filter_configuration"]
    }
    if dash["published"] or (len(charts), len(sources), len(defaults)) != (69, 12, 6):
        raise ValueError("Incomplete shadow dashboard")

    def query(sql):
        return trino_query("http://127.0.0.1:38085", sql)

    for chart in charts:
        check_chart(chart, sources[chart["dataset_uuid"]], defaults, query)
    print("PASS", len(charts), len(sources), len(defaults), release.run_id)


if __name__ == "__main__":
    main()
