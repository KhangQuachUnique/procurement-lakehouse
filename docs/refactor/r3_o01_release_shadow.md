# R3 · O01 — Gold publish theo manifest trên shadow

## Thay đổi

`gold rebuild --publish-manifest` stage 10 bảng Core và 17 bảng Mart vào nhánh WAP riêng của lượt chạy. Mart đọc các snapshot Core đã stage. Quality gate chạy trước khi công bố manifest. PostgreSQL ghi output refs, chuyển con trỏ active và đánh dấu receipt `PUBLISHED` trong một transaction. Receipt giữ input Silver snapshots, ngày và kết quả quality gate. Mỗi lần chuyển con trỏ tăng generation để chặn writer cũ, kể cả sau rollback về cùng run ID.

Reader lấy một manifest cho cả truy vấn. Mỗi bảng trong SQL dùng `FOR VERSION AS OF <snapshot-id>` từ manifest đó. Rollback kiểm tra snapshot cũ còn ref rồi chuyển lại con trỏ. Các nhánh WAP bảo vệ snapshot đã dùng trong thử nghiệm.

Chế độ này chạy với hai namespace shadow riêng cho Core và Mart. Đường incremental và Superset đang đọc theo cấu hình hiện có. Namespace đang phục vụ giữ nguyên.

## Nghiệm thu

| Tiêu chí | Kết quả |
|---|---|
| Rebuild thật và Trino đọc bằng một manifest có 27 snapshot | PASS. Trino tính được cùng 2,75 tỷ đồng trên Core và Mart của release đầu. |
| Job lỗi sau khi stage bảng Mart đầu tiên | PASS. Trino vẫn đọc 2,75 tỷ đồng ở cả hai tầng. Watermark giữ release cũ. |
| Mất xác nhận sau khi PostgreSQL commit | PASS. Xác nhận lại qua manifest đã lưu. Reader mới đọc 2,65 tỷ đồng ở cả hai tầng. Reader đã pin vẫn đọc 2,75 tỷ đồng. |
| Rollback và chặn writer bị stale sau rollback | PASS. Trino trở về 2,75 tỷ đồng ở cả hai tầng. Writer dùng generation cũ bị từ chối. Transaction bị từ chối không tạo manifest hay receipt `PUBLISHED`. |
| Fast suite, unit CLI/Gold, Ruff và Pyright | PASS. 553 fast test, 15 unit test CLI/Gold. Ruff, Pyright và `git diff --check` đạt. |
| Regression Iceberg của đường hiện có | 12 PASS, 1 XFAIL. XFAIL tái hiện O01 khi reader đọc trực tiếp `main`. |
| O01 trên reader đang phục vụ | BLOCKED cho cutover. Chuyển Superset sang pin cùng release vẫn là bước riêng. |

## Còn mở

- Mở rộng manifest sang Silver và Gold incremental để Gold có thể pin cả một release Silver. Kiểm dependency coverage, chạy hết cửa sổ sáu tháng và đo chi phí G01 trên dữ liệu thật.
- Gắn Superset vào release ID cho toàn bộ lần tải dashboard và cache. SQL đọc trực tiếp `main` vẫn mang hành vi cũ.
- Chốt retention cho active/previous và các lượt cần replay. Chạy thử cleanup với candidate lỗi, writer thua CAS và snapshot rollback. Pilot giữ lại các nhánh liên quan khi kết quả commit chưa rõ. Nhánh Core của candidate lỗi sau khi dựng Core có thể còn để kiểm tra.
- Thử chạy đồng thời nhiều writer và nhiều dashboard sessions trên workload thật trước cutover.

## Kiểm chứng lại

[Script kiểm thử tích hợp](../../tests/validation/gold_o01_shadow.py) dùng SeaweedFS 4.46, Trino 476, PostgreSQL 17, Spark 4.0 và Iceberg 1.10.0. Trỏ `O01_DATABASE_URL`, `O01_ICEBERG_URI`, `O01_S3_ENDPOINT` và `O01_TRINO_URI` tới các dịch vụ **dùng một lần** trên loopback. Đặt credentials S3 qua `O01_S3_ACCESS_KEY` và `O01_S3_SECRET_KEY`, rồi truyền JAR Iceberg và Hadoop AWS theo cấu hình Spark hiện tại.

```bash
PYTHONPATH=src:. uv run --locked --no-sync python tests/validation/gold_o01_shadow.py
```
