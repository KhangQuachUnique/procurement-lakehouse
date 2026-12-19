"""Archive reviewed NSO inputs by content, publishing the manifest last."""

import json
import re
from hashlib import sha256

from procurement.silver.nso.ingest import validate_bundle
from procurement.silver.nso.supplements import ANCHOR


def _put(fs, key: str, payload: bytes) -> None:
    path = "bronze/" + key
    if not fs.exists(path):
        fs.call_s3("put_object", Bucket="bronze", Key=key, Body=payload, IfNoneMatch="*")
    if fs.cat_file(path) != payload:
        raise ValueError(f"NSO checksum mismatch at {key}")


def _key(code: str, digest: str) -> str:
    if not re.fullmatch(r"[A-Z0-9_.]+", code) or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid NSO object reference")
    ext = "csv" if code == ANCHOR else "xlsx"
    return f"nso/raw/{digest}.{ext}"


def archive_inputs(fs, files: dict[str, bytes]) -> str:
    validate_bundle(files)
    hashes = {code: sha256(data).hexdigest() for code, data in files.items()}
    for code, data in files.items():
        _put(fs, _key(code, hashes[code]), data)
    manifest = json.dumps(hashes, sort_keys=True).encode()
    version = sha256(manifest).hexdigest()
    _put(fs, f"nso/releases/{version}.json", manifest)
    return version


def load_inputs(fs, version: str) -> dict[str, bytes]:
    if not re.fullmatch("[0-9a-f]{64}", version):
        raise ValueError("Invalid NSO version")
    payload = fs.cat_file(f"bronze/nso/releases/{version}.json")
    if sha256(payload).hexdigest() != version:
        raise ValueError("NSO manifest checksum mismatch")
    files = {}
    for code, digest in json.loads(payload).items():
        data = fs.cat_file("bronze/" + _key(code, digest))
        if sha256(data).hexdigest() != digest:
            raise ValueError(f"NSO checksum mismatch for {code}")
        files[code] = data
    return files
