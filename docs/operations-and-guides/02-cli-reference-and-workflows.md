# CLI vận hành

Từ thư mục gốc, dùng `infra/live/run.sh` hoặc `.venv/bin/lakehouse`. Cả hai gọi [cùng module](../../src/procurement/cli/lakehouse.py). Lệnh `ingest` độc lập vẫn dùng chung dịch vụ nạp Bronze.

| Lệnh sau `infra/live/run.sh` | Tác dụng |
|---|---|
| `ingest --help` | Xem tùy chọn nguồn, ngày, năm và khoảng ngày |
| `watch status` | Đọc trạng thái watcher |
| `watch seed` | Cập nhật danh sách thông báo cần kiểm tra |
| `watch check` | Kiểm tra thông báo đến hạn |
| `watch both` | Seed và kiểm tra, giống lịch 09:00 |
| `run` | Chạy job Dagster `sync_silver_gold` |
| `verify` | Chạy job Dagster `verify_release`, có ghi nhật ký chạy |
| `dagster job list -m procurement.orchestration.definitions` | Liệt kê các job của code location đang chạy |

## Phát hành

`compare` và `backup` là bước kiểm soát của đợt chuyển R6. Mốc `data/r6/r5_baseline.json` được xuất từ snapshot R5 trước khi gỡ shadow, bản sao ở `data/archive/20261220/`. Phạm vi so sánh cũ không tự mở rộng sang kỳ mới. `activate` dùng cho dashboard tham chiếu. Để kiểm tra bản phân tích 21, chạy `bash infra/r6/explorer.sh verify`. Xem [quy trình phát hành](../refactor/market_explorer.md).

Các lệnh `silver` và `gold` cũ đã ngừng đăng ký. Công cụ replay cũ chỉ dành cho môi trường tách biệt. Không chạy seed hay bootstrap hạ tầng như một bước đồng bộ hằng ngày.
