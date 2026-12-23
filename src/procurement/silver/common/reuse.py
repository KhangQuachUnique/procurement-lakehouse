"""Bóc JSON một lần rồi dùng chung cho mọi bảng con của một lô."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_frames: ContextVar[list[DataFrame] | None] = ContextVar("silver_reuse", default=None)


@contextmanager
def reuse_scope() -> Iterator[None]:
    """Giữ các bảng tạm của `reuse_parsed` tới hết lô, sau đó giải phóng."""
    frames: list[DataFrame] = []
    token = _frames.set(frames)
    try:
        yield
    finally:
        _frames.reset(token)
        for frame in frames:
            try:
                frame.unpersist()
            except Exception:
                pass


def reuse_parsed(staged: DataFrame) -> DataFrame:
    """Lưu tạm bảng đã bóc JSON. Ngoài `reuse_scope` thì trả lại nguyên bảng.

    Chia sẵn theo `revision_id` để bước lấy bản mới nhất ở từng bảng con khỏi trộn dữ liệu lại.
    Payload gốc chỉ cần cho dòng bị cách ly nên không lưu cho các dòng còn lại.
    """
    frames = _frames.get()
    if frames is None:
        return staged
    kept = (
        staged.withColumn(
            "_raw_payload", F.when(F.col("_quarantine_reason").isNotNull(), F.col("_raw_payload"))
        )
        .repartition("revision_id")
        .persist(StorageLevel.DISK_ONLY)
    )
    frames.append(kept)
    return kept
