"""Canonical three-bucket layout. Versioning belongs in table contracts and releases."""

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class LayerBuckets:
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"

    def __post_init__(self):
        if (self.bronze, self.silver, self.gold) != ("bronze", "silver", "gold"):
            raise ValueError("Layered storage requires bronze, silver and gold")

    def bronze_key(self, key: str) -> str:
        """Keep the original source slug, table and complete attempt lineage."""
        parts = key.split("/")
        if (
            len(parts) != 6
            or parts[:2] != ["bronze", "muasamcong"]
            or not re.fullmatch(r"[a-z0-9_]+", parts[2])
            or not re.fullmatch(r"source_date=\d{4}-\d{2}-\d{2}", parts[3])
            or not re.fullmatch(r"run_id=[a-zA-Z0-9_-]+", parts[4])
            or not re.fullmatch(r"[a-zA-Z0-9_.-]+\.parquet", parts[5])
        ):
            raise ValueError("Unknown Bronze path, refusing automatic remap")
        return "vneps/" + "/".join(parts[2:])
