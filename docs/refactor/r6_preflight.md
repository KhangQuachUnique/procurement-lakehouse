# R6.1 · Kiểm tra trước chuyển luồng · 19/12/2026

**PASS cấu hình và đối chiếu kho mới. Chưa chuyển production.** [Số liệu](runtime/r6_preflight.json) · [Release tham chiếu](r5_final.md)

| Bucket cố định | Thư mục đã xác minh | Vai trò |
|---|---|---|
| `bronze` | `vneps/`, `nso/` | Dữ liệu đầu vào |
| `silver` | `shadow_vneps/`, `shadow_nso/` | Namespace Iceberg đã kiểm |
| `gold` | `shadow_v4_ytd/`, `shadow_r5_recovery/` | Serving và bản diễn tập khôi phục |

Trong chế độ phân tầng, writer yêu cầu OBJECT_STORAGE_BUCKET=bronze. Spark và Trino dùng s3://silver và s3://gold. Tên phiên bản thuộc mô hình và release. Giữ các đường dẫn metadata Iceberg hiện tại. Không di chuyển thư mục bằng tay. Cấu hình kho đơn cũ vẫn phục vụ trước cutover.

- Đã chốt S02. Silver giữ quan sát hằng ngày. Đường đọc contract_revision của Gold giữ quan sát sớm nhất mỗi revision_id theo source_date. Khóa khác nhau vẫn được giữ. V4 hiện chưa sử dụng bảng hợp đồng này.
- Đã chốt G07 phương án A. Dùng thứ tự hiện hành theo phiên bản rồi ngày công bố tại cutoff. Giữ RESULT_CONFLICT khi nhiều kết quả ứng viên. Duy trì release trước để tái hiện báo cáo.
- So 10.608 con trỏ và 13.661 file manifest, không chênh commit, đường dẫn sau ánh xạ, kích thước hay SHA-256 khai báo. Fingerprint và snapshot Gold khớp R5 Final. Không băm lại nội dung file ở bước này.
- 18 cặp nguồn–ngày sau 31/10 có trong cả hai kho Bronze. Mở thầu tới 06/11, dự án tới 04/11, bốn nguồn còn lại tới 02/11. Giữ cutoff tháng 10 cho dashboard. Chưa xác minh Silver sau cutoff.
- Kiểm thử đạt 607 test nhanh và 3 test Spark Gold, gồm S02, G07, giữ conflict. Ruff, Pyright theo phạm vi và git diff --check đạt.

## Điều kiện chuyển luồng

Chạy `PYTHONPATH=src:. .venv/bin/python tests/validation/r6_preflight.py` ngay sau khi tạm dừng writer để so lại cả hai DB. Hai giao dịch chỉ đọc độc lập không khóa ghi liên hệ thống. Không coi kết quả hiện tại là đảm bảo không có thay đổi sau khi kiểm.

Tại thời điểm kiểm, Docker production chạy PostgreSQL, SeaweedFS, Trino, Superset. Không thấy Dagster đang chạy trên máy. Job V4 hiện yêu cầu DB và namespace shadow. Cần tách cấu hình chạy production, kiểm writer và xử lý phần sau cutoff, kiểm bundle Superset qua kết nối mới, chốt cửa sổ chuyển và rollback trước khi đổi routing. Nếu có lệch, giữ hệ thống cũ. Chưa đổi service, lịch, biến môi trường đang dùng, dữ liệu hay snapshot.
