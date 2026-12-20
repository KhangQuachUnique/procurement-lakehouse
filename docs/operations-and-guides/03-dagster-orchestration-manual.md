# Dagster

[Đồ thị asset](http://127.0.0.1:3000/asset-groups) dùng một code location [procurement.orchestration.definitions](../../src/procurement/orchestration/definitions.py). Khi cấu hình thiếu, job từ chối truy cập kho thay vì chuyển sang writer cũ.

| Lịch | Job | Giờ Việt Nam |
|---|---|---|
| bronze_daily_schedule | bronze_backfill_job | 08:00 |
| opening_daily | bid_opening_watcher_job | 09:00 |
| layered_daily | sync_silver_gold | 10:00 |

`verify_release` kiểm tra con trỏ release. Job đối soát `verify_star_dashboard` nằm trong code location riêng `procurement.orchestration.star`, ngoài đồ thị production, cần kho thử nghiệm riêng sau khi dọn shadow. Luồng chính `sync_silver_gold` tính fact theo các đầu vào thay đổi, xác minh và tổng hợp ra bốn bảng dashboard. Xem [sơ đồ và khôi phục](../refactor/gold_star_shadow.md). Không có sensor tự cào lặp. Ba lịch độc lập nên cần kiểm tra trạng thái Bronze và watcher khi một lịch thất bại.

## Đọc lineage

Thu gọn các nhóm Silver theo nghiệp vụ và mở nhóm cần xem. Mỗi fact nối trực tiếp tới các bảng đầu vào. Trong lịch sử materialization của bảng Silver, `silver_release` là mã manifest chung, còn `snapshot_id` là phiên bản Iceberg của riêng bảng đó.

Job `sync_silver_gold` dùng chung một tiến trình cho hai bước. Gold chỉ dùng mã Silver do bước đầu của cùng run cung cấp. Nếu cần chạy lại sau lỗi, chọn cả job để xác minh lại Silver. Chạy riêng Gold sẽ dừng khi thiếu mã release. Các manifest cũ vẫn được lưu.

## Chạy và theo dõi

1. Mở Jobs, chọn job và xem cấu hình ở Launchpad. Bronze dùng partition ngày. Với nhiều ngày dùng Backfill.
2. Theo dõi Runs và Asset Graph. Bronze mở thầu phụ thuộc thông báo mời thầu. Trong job đồng bộ, mỗi lớp dùng chung một phiên Spark. Gói Superset chỉ xuất hiện khi các mart thành công.
3. Kiểm tra release bằng `infra/live/run.sh verify`. NSO được nhập riêng. Xem [cách vận hành và đối soát](../refactor/cutover.md).

Khi thay đổi code, đợi các run kết thúc rồi chạy `systemctl --user restart procurement-dagster.service`. Kiểm tra lại ba lịch. Không khởi động Dagster thứ hai với cùng trạng thái.
