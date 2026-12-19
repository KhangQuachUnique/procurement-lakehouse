# R4 · F03 và số thông báo mời thầu

**PASS trên shadow** cho [F03](../../src/procurement/gold/core/notice_v4.py) và [M03/M08](../../src/procurement/gold/marts/notice_market.py) theo chính sách thử nghiệm. Chưa đổi runner, bảng hay dashboard đang phục vụ. Dữ liệu tính theo ngày sự kiện trên snapshot đã chọn, chưa tái dựng thời điểm hệ thống thực biết thông tin.

## Quy tắc thử nghiệm

- Một dòng mỗi family × business number. Standard và VK/ADB dùng notify_no, reoffer dùng reoffer_no và reoffer_version đúng như Silver. Chọn bản đến ngày chốt theo phiên bản số, thời điểm công bố và ingest. Giữ lý do loại nếu đồng hạng, xung đột family hoặc thời điểm gốc không thống nhất.
- Đếm TBMT standard và VK/ADB. Giữ riêng TMT và CGTTRG. Hủy sau công bố không xóa sự kiện công bố. Giờ mở theo lịch chỉ là scheduled_open_at. F04 cần bằng chứng mở thực tế.
- Lấy original_published_at theo Asia/Ho_Chi_Minh. Khi thiếu chỉ dùng bản 00 quan sát được. Nếu giờ gốc muộn hơn giờ ghi nhận nhưng cùng ngày, vẫn dùng ngày và để first_published_at NULL. Sai khác ngày thì loại. Trino mặc định UTC làm 156 dòng lệch ngày so với public_date trong mẫu source_date, đổi sang múi giờ Việt Nam còn 0.
- F01 và F03 dùng chung [quy tắc địa lý theo revision](../../src/procurement/gold/core/geography.py). F03 lấy địa điểm từ chính thông báo. Chỉ gán package_key khi ID nguồn khớp duy nhất. Không suy ra một vòng trên mỗi thông báo.

## Bằng chứng từ 01/05 đến hết 31/10/2026

Đọc toàn bộ lịch sử đến ngày chốt, sau đó lọc ngày công bố đầu tiên. Snapshot notice_revision 7659926017216566459, notice_location 3604608815077802967, package_revision 9197855423406081496.

| Nhóm | Số thông báo | Version > 0 | Chưa khớp ID gói | Địa lý chưa rõ |
|---|---:|---:|---:|---:|
| TBMT standard | 56.261 | 5.520 | 4.333 | 36 |
| TBMT VK/ADB | 3.933 | 368 | 129 | 11 |
| Tổng TBMT | 60.194 | 5.888 | 4.462 | 47 |

- PASS Spark và Trino cùng 60.194 TBMT, 38 dòng chỉ dùng được ngày. M08 trả NULL khi kỳ dữ liệu bắt đầu tháng 5. Còn 127 TMT và 8.403 CGTTRG ngoài KPI. Mẫu source_date trước đó có 8.412 CGTTRG, gồm 9 dòng có ngày gốc trước kỳ.
- PASS [SQL đối soát](../../tests/validation/gold_notice_r0_trino.sql) qua các query 20261217_145423_00092_2ea87, 20261217_145423_00093_2ea87 và 20261217_145423_00094_2ea87. Không có khóa family × business number với nhiều revision trong snapshot đến ngày chốt. Trường hợp nhiều bản sửa kiểm bằng fixture.
- PASS 5 test liên quan F01–F03 trong 17,76 giây. [Test F03](../../tests/unit/spark/gold/test_notice_v4.py) gồm nhiều revision, reoffer, thiếu ngày, hủy, trùng địa điểm, xung đột phiên bản, family và mốc công bố. Ruff, Pyright module thay đổi và git diff --check đạt.
- **BLOCKED cho nối gói ngoài ID.** Trong 4.462 thông báo không khớp ID ở toàn snapshot, 3.904 có đúng một ứng viên cùng mã gói và kế hoạch, 558 không khớp mã. Chưa duyệt dùng ứng viên để gán tiền hoặc trạng thái vòng. Không loại các thông báo này khỏi phép đếm công bố.
- Trước phát hành cần duyệt chính sách TBMT/TMT/CGTTRG, điều kiện thời điểm và coverage đầu năm. Đối chiếu số vòng F04 với bằng chứng mở và kết quả trước V03. Rollback bằng cách ngừng dùng projection shadow.

Chạy lại với JDK 21 và PYSPARK_SUBMIT_ARGS gồm Iceberg Spark runtime 4.0 và AWS bundle 1.10.0.

```bash
PYTHONPATH=src .venv/bin/python tests/validation/gold_notice_v4.py
.venv/bin/pytest -q tests/unit/spark/gold/test_notice_v4.py tests/unit/spark/gold/test_plan_v4.py
```
