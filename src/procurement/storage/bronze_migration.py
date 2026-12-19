"""Verified Bronze copy for an isolated target. Metadata publication stays with the caller."""

from hashlib import sha256

from procurement.storage.layers import LayerBuckets


def copy_verified(source, target, row, layout: LayerBuckets) -> bool:
    """Resume by content. Never delete or overwrite a mismatched object."""
    key = layout.bronze_key(row.object_key)
    if row.bucket == layout.bronze:
        raise ValueError("Source and destination Bronze bucket must differ")
    destination = f"{layout.bronze}/{key}"

    def verify(payload):
        if len(payload) != row.size_bytes or sha256(payload).hexdigest() != row.sha256:
            raise ValueError(f"Checksum mismatch for {row.commit_id}/{row.file_number}")

    if target.exists(destination):
        verify(target.cat_file(destination))
        return False
    payload = source.cat_file(f"{row.bucket}/{row.object_key}")
    verify(payload)
    target.call_s3("put_object", Bucket=layout.bronze, Key=key, Body=payload, IfNoneMatch="*")
    verify(target.cat_file(destination))
    return True
