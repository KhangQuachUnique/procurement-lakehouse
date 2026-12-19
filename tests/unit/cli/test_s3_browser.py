from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import Mock

import pytest

spec = spec_from_file_location(
    "console", Path(__file__).resolve().parents[3] / "infra/live/console.py"
)
assert spec and spec.loader
console = module_from_spec(spec)
spec.loader.exec_module(console)


def test_only_list_allowed_bucket():
    fs = Mock()
    for bucket, prefix in [("other", ""), ("silver", "../"), ("bronze", "folder")]:
        with pytest.raises(ValueError):
            console.listing(fs, bucket, prefix, "")
    fs.call_s3.assert_not_called()
    fs.call_s3.return_value = {
        "CommonPrefixes": [{"Prefix": "mart/a/"}],
        "NextContinuationToken": "next",
    }
    assert console.listing(fs, "gold", "mart/", "start") == {
        "items": [{"key": "mart/a/", "dir": True}],
        "next": "next",
    }
    fs.call_s3.assert_called_once_with(
        "list_objects_v2",
        Bucket="gold",
        Prefix="mart/",
        Delimiter="/",
        MaxKeys=200,
        ContinuationToken="start",
    )
