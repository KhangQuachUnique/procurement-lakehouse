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

`run` tính lại và phát hành 14 bảng Gold cùng lúc, dashboard đọc trực tiếp nên không cần bước công bố riêng. Dùng `verify` để đối chiếu bản đang phục vụ. Các lệnh `compare`, `backup` và `activate` của đợt chuyển R6 đã bỏ. Xem [cách sửa SQL dashboard](../refactor/market_explorer.md#kiểm-tra-và-phát-hành).

Các lệnh `silver` và `gold` cũ đã ngừng đăng ký. Công cụ replay cũ chỉ dành cho môi trường tách biệt. Không chạy seed hay bootstrap hạ tầng như một bước đồng bộ hằng ngày.
