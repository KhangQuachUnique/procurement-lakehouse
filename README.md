# Procurement Lakehouse

Dữ liệu đấu thầu công Việt Nam từ VNEPS và số liệu kinh tế NSO. Dagster điều phối các bước, Spark xử lý dữ liệu, Iceberg lưu bảng và Superset truy vấn các snapshot đã duyệt qua Trino.

[Dashboard chính · Bốn nhóm địa phương và thị trường](http://127.0.0.1:8088/superset/dashboard/27/) · [Dagster](http://127.0.0.1:3000/) · [SeaweedFS Filer](http://127.0.0.1:8888/buckets/)

## Luồng đang vận hành

| Giờ Việt Nam | Job Dagster | Kết quả |
|---|---|---|
| 08:00 | `bronze_backfill_job` | Bù ngày thiếu hoặc làm mới các ngày gần nhất của sáu nguồn VNEPS |
| 09:00 | `bid_opening_watcher_job` | Theo dõi các thông báo có kết quả mở thầu muộn |
| 10:00 | `sync_silver_gold` | Đọc commit Bronze, đồng bộ Silver, tính 14 bảng Gold |
| Thủ công | `verify_release` | Đối chiếu manifest, release và snapshot phục vụ |

Ba lịch chạy độc lập. Trong job đồng bộ, Gold chỉ chạy khi Silver trả về release hợp lệ. Refresh rỗng giữ dữ liệu Silver hiện có. Dashboard đọc trực tiếp các bảng này nên tự có số mới.

- **Bronze** lưu Parquet tại [bronze/vneps](http://127.0.0.1:8888/buckets/bronze/vneps/) và tài liệu nguồn tại [bronze/nso](http://127.0.0.1:8888/buckets/bronze/nso/). Tra commit hiện hành qua PostgreSQL.
- **Silver** có 21 bảng VNEPS và một bảng quan sát NSO nhập riêng. Mỗi release VNEPS ghi lại các snapshot đầu vào.
- **Gold** có [4 dim, 5 fact và 5 mart](docs/refactor/gold_tables.md) tại [gold/mart](http://127.0.0.1:8888/buckets/gold/mart/). [Dashboard chính](docs/refactor/market_explorer.md) đọc trực tiếp các bảng này.

## Kiểm tra trên máy đã triển khai

Chạy từ gốc repo. Compose dùng các volume ngoài đã có dữ liệu. Xem [hướng dẫn môi trường](docs/operations-and-guides/01-environment-setup-and-docker.md) trước khi cài trên máy khác.

```bash
docker compose ps
infra/live/run.sh --help
infra/live/run.sh verify
infra/live/run.sh watch status
infra/live/run.sh ingest --resource all --date 2026-10-31 --dry-run --json
```

Sau khi cài package, `.venv/bin/lakehouse` và `infra/live/run.sh` gọi cùng một CLI. Chỉ chạy `infra/live/run.sh run` khi cần cập nhật Silver và Gold và không có job ghi đang chạy.

## Tài liệu

- [CLI](docs/operations-and-guides/02-cli-reference-and-workflows.md) · [Dagster](docs/operations-and-guides/03-dagster-orchestration-manual.md) · [Backfill và xử lý lỗi](docs/operations-and-guides/04-backfill-and-troubleshooting.md)
- [Chuyển hệ thống và khôi phục](docs/refactor/cutover.md) · [Dashboard và phát hành](docs/refactor/market_explorer.md)
- [Dữ liệu NSO và quy đổi 34 tỉnh](docs/refactor/r4_vn34_2020.md) · [Các quyết định kiến trúc](docs/decisions/)
- [Kế hoạch refactor và báo cáo lịch sử](docs/refactor/REFACTOR_IMPLEMENTATION_PLAN.md) · [Spark trên K3s và chế độ local](infra/k3s/README.md)

## Giấy phép

[MIT](LICENSE)
