# Dagster

[Đồ thị asset](http://127.0.0.1:3000/asset-groups) dùng một code location [procurement.orchestration.definitions](../../src/procurement/orchestration/definitions.py). Khi cấu hình thiếu, job từ chối truy cập kho thay vì chuyển sang writer cũ.

| Lịch | Job | Giờ Việt Nam |
|---|---|---|
| bronze_daily_schedule | bronze_backfill_job | 08:00 |
| opening_daily | bid_opening_watcher_job | 09:00 |
| layered_daily | sync_silver_gold | 10:00 |

`verify_release` kiểm tra con trỏ release. `verify_star_dashboard` là job đối soát shadow chạy tay. Luồng chính `sync_silver_gold` tính fact theo các đầu vào thay đổi, xác minh và tổng hợp ra bốn bảng dashboard. Xem [sơ đồ và khôi phục](../refactor/gold_star_shadow.md). Không có sensor tự cào lặp. Ba lịch độc lập nên cần kiểm tra trạng thái Bronze và watcher khi một lịch thất bại.

## Chạy và theo dõi

1. Mở Jobs, chọn job và xem cấu hình ở Launchpad. Bronze dùng partition ngày. Với nhiều ngày dùng Backfill.
2. Theo dõi Runs và Asset Graph. Bronze mở thầu phụ thuộc thông báo mời thầu. Trong job đồng bộ, mỗi lớp dùng chung một phiên Spark. Gói Superset chỉ xuất hiện khi các mart thành công.
3. Kiểm tra release bằng `infra/live/run.sh verify`. NSO được nhập riêng. Xem [cách vận hành và đối soát](../refactor/cutover.md).

Khi thay đổi code, đợi các run kết thúc rồi chạy `systemctl --user restart procurement-dagster.service`. Kiểm tra lại ba lịch. Không khởi động Dagster thứ hai với cùng trạng thái.
