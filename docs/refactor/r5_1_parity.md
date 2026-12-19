# R5.1 · Đối soát cập nhật và khôi phục

18/12/2026 · [Bằng chứng](runtime/r5_1_parity.json) · [Bản R5](r5_complete.md) · [Kế hoạch](REFACTOR_IMPLEMENTATION_PLAN.md)

## Kết luận về lịch sử Silver

**PASS kiểm tra nguồn, BLOCKED cho thay đổi thực toàn luồng.** [Truy vấn chỉ đọc](../../tests/validation/gold_v4_history.py) kiểm tra cả 13 pin của R5 còn trong lịch sử và đọc được qua Trino. Lấy snapshot đầu và cuối trong lịch sử còn thấy, cùng pin R5, gộp các ID trùng nhau. Kiểm tra thêm ba mốc award_lot của [lần so số dòng](../../tests/validation/gold_v4_snapshot_delta.sql). Tổng cộng 29 lượt đọc. Với mỗi bảng, số dòng, checksum cột định danh đầu tiên và checksum toàn bộ các cột theo schema R0 trùng nhau giữa các mốc đã chọn. Có 20.057.868 dòng cộng trên 13 bảng ở một bộ pin, gồm cả bảng con.

Lọc theo source_date trong 2023–2025. Ngày này có thể khác ngày nghiệp vụ. Không suy rộng sang nguồn ngoài cửa sổ, các snapshot trung gian chưa đọc hoặc các thay đổi đã bị hoàn tác. Checksum dùng để tìm ứng viên thay đổi, có khả năng va chạm. Chưa xác định được hai bộ snapshot đồng nhất có sửa hoặc rút thật trong kỳ. Không coi các bản đầu của 13 bảng là một release đồng bộ.

Truy vấn gộp ban đầu vượt mức 768 MB mỗi node của Trino. Đã chuyển sang từng snapshot với task_concurrency=1 trong từng truy vấn, giữ nguyên cấu hình dịch vụ. Trong JSON, mỗi dòng kết quả gồm thứ tự snapshot từ 0, số dòng, checksum định danh, checksum nội dung. Trường query lưu Trino query ID theo cùng thứ tự.

## Kiểm thử có kiểm soát

**PASS trên dữ liệu kết hợp.** [Bài thử Spark](../../tests/validation/test_v4_parity.py) dùng catalog Hadoop Iceberg tạm. Ba bảng kế hoạch, gói và địa điểm là dữ liệu dựng riêng. Ba nhóm kết quả, vòng thầu và dashboard dùng lại đầu ra Parquet R5 từ dữ liệu thật. NSO nạp từ cùng bộ nguồn một lần cho cả ba lượt. Ngày chốt 31/12/2025.

1. Tạo A với 38 kế hoạch trong 36 tháng. Tính đủ bốn nhóm.
2. Tạo snapshot B bằng cách rút một kế hoạch và chuyển ngày công bố của một kế hoạch khác từ tháng 12/2024 sang tháng 1/2025. Giữ nguyên các gói liên kết. Dùng cache A chỉ chạy lại nhóm plans.
3. Tính lại B bằng cache mới. So tên và thứ tự cột cùng toàn bộ giá trị theo đa tập, giữ nguyên số lần xuất hiện và số thập phân. Cả 147 dòng khớp trên bốn bảng, gồm 3 dòng quốc gia theo năm, 102 tỉnh–năm, 36 tháng và 6 nhóm nhà thầu theo năm. Retry B không chạy lại nhóm nào.

| Tháng | Chênh số kế hoạch | Chênh giá gói quan sát trong mẫu thử |
|---|---:|---:|
| 12/2024 | −2 | −2.073 VND |
| 01/2025 | +1 | +1.036 VND |

Chỉ hai tháng trên thay đổi về số lượng và tiền kế hoạch. Đây là phép thử biến đổi nguồn cho riêng nhóm kế hoạch. Các nhóm còn lại được đọc lại từ đầu ra cố định khi tính B độc lập. Không dùng kết quả này để tuyên bố đã kiểm lại tất cả biến đổi từ Silver thật. Tái sử dụng cache của ba nhóm cũng không bảo đảm chỉ ghi một bảng Iceberg vì release_id có thể đổi trên mọi dòng.

## Cách chạy lại

Dùng môi trường và bốn nhóm ANNUAL_INPUTS từ [hướng dẫn R5](r5_complete.md#chạy-lại). Đặt R0_ICEBERG_JAR theo mục hồi quy R5. Trino mặc định ở 127.0.0.1 cổng 8085. Chạy tuần tự để hạn chế RAM.

```bash
.venv/bin/python tests/validation/gold_v4_history.py
.venv/bin/pytest -q -s -m integration tests/validation/test_v4_parity.py
bash tests/validation/run_v4_shadow.sh
.venv/bin/pytest -q --ignore=tests/unit/spark
```

## Khôi phục khi mất phản hồi

Trước thay đổi, [publish_annual](../../src/procurement/gold/marts/serving_v4.py) tạo receipt RUNNING rồi gọi publish. Nếu lỗi trước giao dịch, receipt có thể treo ở RUNNING. Nay [fail_if_running](../../src/procurement/gold/control/watermarks.py) chỉ đổi RUNNING sang FAILED theo namespace và run ID. Nếu PostgreSQL chưa sẵn sàng khi ghi nhận lỗi, exception gốc kèm chú thích để kiểm tra lại receipt sau phục hồi. Không tự xóa nhánh, bảng hoặc snapshot.

**PASS trên Docker tạm.** [Bài thử](../../tests/validation/gold_v4_serving.py) chèn lỗi ngay hai phía của lời gọi publish trên cùng dữ liệu thực R5. Lần trước giao dịch giữ nguyên manifest cũ và ghi FAILED. Lần sau giao dịch giữ PUBLISHED và đúng run ID mới. Retry trả cùng release. Đã kiểm tra rollback, tháng thiếu bị chặn, phục hồi bốn bảng và đối chiếu từng dòng. Hai lỗi được mô phỏng tại biên lời gọi Python. Chưa kiểm mất toàn bộ PostgreSQL hay tiến trình bị dừng đột ngột.

**Kiểm tra chéo hai môi trường.** [compare_shadow_backups](../../tests/validation/gold_v4_review.py) kiểm SHA-256 từng Parquet, schema, số lần xuất hiện và giá trị trong ZIP R5 và ZIP vừa tạo. Cả 147 dòng khớp sau khi tách riêng nso_release_id. Mỗi ZIP chỉ có một mã NSO. Hai mã khác nhau vì manifest NSO chứa ID snapshot tạo ở từng kho Iceberg tạm nên fingerprint tổng thể cũng khác. Phép so incremental và rebuild trong cùng môi trường ở trên giữ nguyên cả mã NSO. Ba gói bàn giao R5 còn nguyên checksum.

**Hồi quy đạt.** 581 kiểm thử nhanh đạt, 73 bỏ chọn, 42 cảnh báo. Bài thử Spark R5.1 chạy riêng đạt trong 101,15 giây. Superset tạm chạy lại thành công 150 truy vấn API trên hai release và bản tĩnh. Ruff, Pyright cho các module thay đổi và git diff --check đạt.

## Phạm vi còn mở

- Khi có cặp pin chứa thay đổi thật, chạy lại A rồi B cùng cache và B với cache mới, chốt cùng bộ NSO. So cả bốn bảng gồm các ID phát hành khi dùng cùng pin. Cần đối chiếu cả sự kiện có ngày nghiệp vụ khác source_date.
- Nếu lỗi trước giao dịch, các nhánh đã ghi chưa được kích hoạt có thể vẫn tồn tại. Giữ nguyên để điều tra, đưa vào chính sách retention sau phê duyệt. Chưa thay đổi Silver, Bronze, lịch chạy, route hay production.
- Trước R6 vẫn cần kiểm backup metadata, tải đồng thời, lịch vận hành và các điều kiện R0–R3 còn mở. Không tự chuyển môi trường.
