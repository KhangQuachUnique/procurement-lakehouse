# R5.3 · Ba bucket trên SeaweedFS

18/12/2026 · [Bằng chứng](runtime/r5_3_storage.json) · [Điều kiện trước R6](r5_2_readiness.md)

## Thiết kế đã thử trên shadow

SeaweedFS 4.46 hỗ trợ `mini -tableBucket=silver,gold` và `S3_BUCKET=bronze` trên cùng một dịch vụ. Mỗi table bucket có REST catalog riêng. Thử chỉ khai báo silver, yêu cầu tạo namespace ở gold trả 404 dù API config trả prefix gold. Khi khai báo cả hai, tạo được namespace ở cả hai catalog.

| Đích | Đường dẫn | Cách sử dụng |
|---|---|---|
| Bronze | `s3://bronze/vneps/<table>/source_date=.../run_id=.../<file>` | Đổi prefix, giữ tên bảng, ngày, run ID, tên file và commit ID. Metadata ở PostgreSQL |
| Silver | `s3://silver/vneps/<table>/` | Spark và Trino dùng `silver.vneps.<table>` |
| Gold | `s3://gold/mart/<table>/` | Spark và Trino dùng `gold.mart.<table>` |

Đề xuất dùng thêm `bronze/nso/datasets`, `silver.nso`, `silver.quality` và `gold.core`. Không tự đổi tên hay di chuyển file do Iceberg quản lý. Dùng các namespace ngắn vì tên catalog đã thể hiện tầng.

[LayerBuckets](../../src/procurement/storage/layers.py) kiểm tra ba tên riêng biệt và mapping. [Spark](../../src/procurement/spark/spark_session.py) nhận `layers=LayerBuckets()` khi khởi tạo session mới. [Trino](../../infra/trino/entrypoint.sh) nhận `LAYERED_STORAGE=true` và cho phép cấu hình SILVER_BUCKET, GOLD_BUCKET. Mặc định giữ catalog cũ. Dùng thư mục cấu hình Trino riêng khi thử để tránh lẫn file catalog cũ. Chưa đổi compose.yaml hay .env đang chạy.

## Kiểm kê và phục hồi

- PASS đọc danh sách object và so PostgreSQL. 10.608 commit hiện hành, 1.800 commit rỗng. 13.597 file hiện hành và 64 file lịch sử. Cả 13.661 đường dẫn ánh xạ duy nhất, object có kích thước khớp, có trường SHA-256. Chưa băm lại toàn bộ dữ liệu.
- Bronze theo manifest chiếm 15.343.605.062 byte (14,29 GiB). Hai bucket nguồn procurement-lakehouse và warehouse lần lượt chứa 14,41 và 18,94 GiB theo kích thước logic. Volume /data còn khoảng 56,69 GiB lúc đo. Đây chưa phải chứng nhận đủ chỗ cho toàn bộ backfill, snapshot, shuffle hoặc bản sao dự phòng. Không cần ZIP để chuyển file. Bản sao cùng ổ đĩa không bảo vệ được khi mất ổ.
- [Sao chép](../../src/procurement/storage/bronze_migration.py) kiểm SHA-256 và kích thước trước và sau ghi. Khi chạy lại, kiểm nội dung đích, bỏ qua file khớp và dừng nếu khác. Dùng IfNoneMatch khi tạo. Chỉ chạy một writer trong diễn tập.
- [Diễn tập](../../tests/validation/storage_shadow.py) dùng pg_dump chỉ đọc schema bronze_meta rồi khôi phục vào PostgreSQL tạm. Chọn cả commit để tránh trộn file trong ngày. Đổi bucket và object_key trong một transaction ở bản sao sau khi xác minh file. Rollback bằng mapping đảo chiều. Không ghi vào PostgreSQL nguồn. File S3 chưa được manifest tham chiếu cần giữ nguyên và phân loại trước khi quyết định xử lý.
- Lần đọc S3A đầu thiếu ObjectTransfer. Bổ sung đúng AWS SDK bundle 2.24.6 đã có theo Dockerfile Spark. Không nâng phiên bản. Đã kiểm thử Spark local và Trino 476. Chưa chạy K3s.

## Chọn dữ liệu chuyển sang bucket mới

Chỉ chuyển theo danh sách commit đã công bố, bao gồm 64 file lịch sử. Tổng file và dòng theo từng commit khớp PostgreSQL. [Kiểm tra ngoài manifest](../../tests/validation/storage_retention.py) đọc thêm 47 Parquet, 11.186 dòng, so từng file với cùng bảng và ngày đang active. So đa tập ngày nguồn, source_id, source_version và JSON payload đã sắp khóa, bỏ thông tin lần cào. Kiểm tra SHA-256 các file đối chứng. Mỗi file ngoài manifest thuộc một cặp bảng và ngày khác nhau.

| Nhóm | Xử lý |
|---|---|
| 34 Parquet, 7.796.452 byte | Bỏ qua khi chuyển. Toàn bộ nội dung đã có trong commit hiện hành. Bảy file thuộc attempt lỗi, 27 chưa khớp attempt |
| 13 Parquet, 9.438.117 byte | Giữ riêng tại nguồn để đối soát, không đưa vào dữ liệu đang phục vụ. Một file thuộc attempt lỗi và 12 chưa khớp attempt. Có 17 dòng khác biệt, tất cả có cùng source_id trong bảng và ngày hiện hành. Chưa kết luận phiên bản nào mới hơn |
| 10.433 object phụ dưới bronze | 4.275 _dlt_loads, 3.953 _dlt_version, 2.204 _dlt_pipeline_state và 1 init. Không đưa vào danh sách Parquet. Giữ nguồn để kiểm khả năng khởi động DLT mới |
| _control, _errors, _events, _ops | Không chuyển kèm file nghiệp vụ. Giữ nguồn vì coverage, watcher, repair, failures và checkpoint vẫn có đường dẫn liên quan trong repo |
| silver/ cũ, warehouse/ | Không copy nguyên cây Iceberg. Giữ rollback, xác minh consumer riêng của gold_ml và bi_experiments trước khi gỡ |

Dòng khác biệt gồm 4 ở khlcnt_bid_package_detail ngày 15/05/2026 và 13 ở project_detail trong tháng 1–2/2026. Không tự ghi đè dữ liệu đã commit. Bằng chứng chứa SHA-256 từng file ngoài manifest và phân loại. Chưa xóa object gốc hoặc thu hồi dung lượng.

**PASS shadow.** Sao chép và thử lại 14 file, 9 commit, 10 bảng thuộc 6 resource, gồm một file lịch sử. Spark kiểm 13 file active với 1.306 dòng, đọc đúng ngày và lineage. Spark ghi Silver và Gold, Trino đọc cả hai và tạo bảng Gold mà Spark đọc lại được. Rollback khớp mapping của toàn bộ lịch sử trong bản sao. Kiểm nghiệm một commit rỗng. 592 test nhanh đạt, 73 bỏ chọn, 42 cảnh báo. Ruff, Pyright trên các file Python thay đổi và git diff --check đạt. **BLOCKED cho cutover** tới khi chạy đủ lịch sử, kiểm lại reader và writer cùng layout.

## Chạy lại

```bash
PYTHONPATH=src:. .venv/bin/python tests/validation/storage_inventory.py
PYTHONPATH=src:. .venv/bin/python tests/validation/storage_retention.py
bash tests/validation/run_storage_shadow.sh
.venv/bin/pytest -q --ignore=tests/unit/spark
```

Hai lệnh đầu chỉ đọc. Lệnh thứ ba yêu cầu Docker, PostgreSQL nguồn đã chạy, Java 21, JAR trong Ivy và tài khoản đọc Bronze. Tạo stack dùng một lần và tự thu dọn. Không dùng như lệnh chuyển production.

## Giới hạn và bước tiếp

R5.4 cần nối đường ghi mới của ingestion với DLT, phát hiện file, watcher, quality, audit và repair. Giữ metadata PostgreSQL là nguồn quyết định, không dùng glob để phục dựng commit. Tiếp tục giữ ngày rỗng theo SKIPPED_EMPTY. Chưa bật writer mới hay thay đổi quy tắc ngày bid_opening. R5.5–R5.8 cần tách catalog đọc Silver và ghi Gold trong runner, cập nhật release reader, kiểm NSO, YTD 2026 đến tháng 10, Dagster và tổng diễn tập. R6 vẫn NO-GO.
