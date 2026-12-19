from datetime import date

import pytest

from procurement.silver.control.manifest import BronzeDayManifest
from procurement.silver.control.receipts import SilverReceipt
from tests.validation.r5_publish import classify
from tests.validation.r5_seed import SPECS

DAY = date(2026, 10, 31)
SPEC = SPECS["contractor_result"]
MANIFEST = BronzeDayManifest(SPEC.name, DAY, "new", "attempt", 965, ())


def receipt(commit="new", status="PUBLISHED", version="spark_contractor_result_v1"):
    return SilverReceipt(SPEC.name, DAY, "silver_spark", commit, version, "batch", status, {}, {})


def test_r5_upgrade_only_published_matching_commit():
    assert classify(SPEC, MANIFEST, receipt(), None) == "seed"
    for old in (None, receipt("old"), receipt(status="FAILED"), receipt(status="SKIPPED_EMPTY")):
        assert classify(SPEC, MANIFEST, old, None) == "replay"
    with pytest.raises(ValueError, match="legacy"):
        classify(SPEC, MANIFEST, receipt(version="unsupported"), None)


def test_r5_resume_preserves_repaired_day():
    done = receipt(version=SPEC.transform_version)
    assert classify(SPEC, MANIFEST, receipt(status="FAILED"), done) == "done"
    for stale in (receipt(), receipt("old", version=SPEC.transform_version)):
        with pytest.raises(ValueError, match="changed"):
            classify(SPEC, MANIFEST, None, stale)
