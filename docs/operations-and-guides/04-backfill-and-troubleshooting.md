# Chạy bù và xử lý lỗi

## Chạy bù Bronze

Xem trước các ngày thiếu commit, tính cả hai đầu mốc.

```bash
infra/live/run.sh ingest --resource all --start-date 2026-10-01 --end-date 2026-10-31 --dry-run --json
```

Bỏ `--dry-run` để nạp ngày thiếu khi không có writer khác. Mặc định dùng lại commit. Chỉ dùng `--refresh` nếu đã xác định cần cào lại. Với mở thầu muộn, xem `infra/live/run.sh watch status` và dùng watcher. Lịch thường nhật tự bù tối đa ba ngày thiếu cũ nhất mỗi lượt.

## Đồng bộ và khôi phục

1. Đối chiếu `bronze_meta.partitions.current_commit_id` với manifest. Filer hiển thị cả file cũ, không cho biết commit đang có hiệu lực.
2. Khi đủ đầu vào, chạy `infra/live/run.sh run`. Kiểm tra receipt Silver và log Dagster. Refresh rỗng giữ dữ liệu Silver. Khi Silver lỗi, xử lý nguyên nhân rồi chạy lại cùng job.
3. Chạy `infra/live/run.sh verify` và `bash infra/r6/explorer.sh verify`. Dashboard vẫn ghim snapshot đã duyệt. Xem [phạm vi Gold và phương án quay lại](../refactor/cutover.md) trước khi đổi kỳ hoặc release.

Nếu trạng thái commit chưa chắc chắn, đối soát attempt và lease trước khi thử lại. Không xóa file, snapshot hay bản ghi metadata để ép chạy lại. Không chạy hai stack trên cùng volume.
