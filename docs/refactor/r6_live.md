# R6 · Vận hành V4 trên máy hiện tại · 19/12/2026

[Dashboard 18](http://127.0.0.1:8088/superset/dashboard/18/) · [Release, lần chạy và SHA-256](runtime/r6_live.json) · [Kiểm tra trước chuyển](r6_preflight.md)

**PASS cho phục vụ V4 và chạy thủ công trên một máy.** Dashboard 18 đã công bố. Dashboard 16 và 17 vẫn mở. PostgreSQL `procurement_green` lưu metadata của luồng mới. Mốc báo cáo là 31/10/2026. Chưa có đủ tháng 11. Không thay đổi lịch cào, không bật daemon và không đổi .env mặc định của luồng cũ.

## Kết quả

| Phạm vi | Kiểm chứng |
|---|---|
| Bronze | 13.661 file theo manifest, 10.608 con trỏ. So lại trước công bố, không có thay đổi đầu vào. Hai prefix bronze/vneps và bronze/nso. Không cào thêm từ bên ngoài. |
| Silver | 21 bảng silver.vneps độc lập, kiểm số dòng và tổng xxhash64 của 33.277.309 dòng so với pin R5 trước catch-up. silver.nso có 3.540 quan sát. Nhập 10.590 receipt từ R5 và xử lý thêm 18 cặp nguồn–ngày với 14.560 dòng. Có 8.808 PUBLISHED và 1.800 SKIPPED_EMPTY. Refresh rỗng bảo toàn dữ liệu. |
| Gold | gold.mart gồm 4 bảng vật lý. EXCEPT ALL hai chiều qua Trino khớp toàn bộ 196 dòng, bỏ qua hai ID release thay đổi do namespace. 4 năm, 136 tỉnh-năm, 46 tháng và 10 cohort-năm. |
| Dagster | 3 lần thành công. Lần đầu 10 phút 48 giây, hai lần sau 46 và 50 giây, không có batch Silver mới, không tạo release Gold mới. Lần thứ ba lưu vào Dagster home riêng. |
| Superset | 6 tab, 50 biểu đồ. Kiểm 50 biểu thức metric đã nhập qua 4 truy vấn nhóm bằng kết nối của Superset. 28 theo năm, 15 theo tháng, 6 theo tỉnh và 1 cohort. Kiểm lại sau công bố. Health OK, trang dashboard chuyển hướng đăng nhập. Chưa kiểm giao diện bằng trình duyệt đăng nhập. |
| Recovery | Sao lưu trước và sau triển khai, kiểm danh mục pg_restore. Khôi phục 4 bảng từ ZIP ra DataFrame khớp bản gốc. Chưa phục hồi toàn hệ thống từ mất máy hoặc đo RTO thực tế. |
| Test | 610 test nhanh đạt, 73 bỏ chọn, 42 cảnh báo. Ruff, Pyright theo phạm vi và git diff --check đạt. |

## Điểm vào

Từ gốc repo, dùng [launcher](../../infra/r6/run.sh) để nhận đúng endpoint và DB. Không dùng Dagster mặc định ở thư mục gốc cho luồng mới. Thư mục làm việc Dagster riêng ngăn nạp .env cũ đè cấu hình.

```bash
bash infra/r6/run.sh dagster job list -m procurement.orchestration.layered -a green_definitions
bash infra/r6/run.sh run
bash infra/r6/bi.sh verify
```

Job `bronze_backfill_job` cho phép chạy theo phân vùng có chủ đích. Job `layered_lakehouse_job` đọc các commit Bronze, cập nhật Silver, khóa theo DB, ghim release rồi tính Gold và xuất bundle. Không chạy hai writer Bronze cho cùng nguồn. Khi chuyển sang ghi dữ liệu mới, chỉ dùng writer của code location green. Chưa kiểm cào thật trên green. Không trộn các con trỏ mới với DB cũ.

Kho dùng ba bucket bronze, silver và gold. Giữ tên Compose `procurement-r5-shadow` để sử dụng đúng volume hiện có. **Volume này đã chứa dữ liệu đang phục vụ. Không chạy down -v hoặc dọn như môi trường thử.** Dịch vụ green tự khởi động lại trừ khi bị dừng thủ công. Nếu tạo lại container Superset hoặc Trino, chạy `bash infra/r6/link.sh` để nối lại bridge nội bộ rồi kiểm tra BI. Không xóa data/r5-final/keys.env hoặc data/r6. Giữ bản sao an toàn bên ngoài máy trước khi bảo trì ổ đĩa. Tại nghiệm thu còn khoảng 28 GB trống, ổ đã dùng 92%.

## Phát hành và rollback

Lần chuyển này dùng `bash infra/r6/run.sh compare` đối chiếu R5, `bash infra/r6/run.sh backup` kiểm phục hồi, `bash infra/r6/bi.sh draft` nhập bản nháp và `bash infra/r6/run.sh activate` công bố. Bước cuối kiểm khóa writer, release, pin Gold, coverage Bronze và truy vấn BI. Dashboard cố định theo pin, không tự nhảy sang lần tính khác. So sánh với R5 dành riêng cho lần chuyển này. Khi KPI thay đổi do dữ liệu mới, cần đối chiếu lại với rebuild cùng kỳ và duyệt mốc tham chiếu mới. Không bỏ qua chênh lệch hoặc tự đóng sổ tháng chưa đủ.

Nếu V4 lỗi, dừng chạy job mới, dùng [dashboard 16](http://127.0.0.1:8088/superset/dashboard/16/) và ẩn riêng dashboard 18 bằng lệnh bên dưới. Lệnh không xóa dashboard, bảng hay snapshot.

```bash
bash infra/r6/bi.sh hold v4_d1b492f02e6043cfabc22c3beff2d91f
```

Nếu đã phát sinh commit mới trên green, đối soát delta trước khi quay lại writer cũ. Không khôi phục đè DB khi có thay đổi chưa đối soát. Hai bản dump trước chuyển là app.dump và superset.dump, sau chuyển là green-first.dump và superset-live.dump trong data/r6. ZIP backup Gold nằm cùng thư mục theo ID release. Backup metadata không chứa toàn bộ dữ liệu S3.
