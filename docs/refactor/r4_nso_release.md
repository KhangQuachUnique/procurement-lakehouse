# R4.N · Sáu workbook NSO và dữ liệu đầu vào Gold

> Báo cáo lịch sử v1. Schema và lệnh nạp hiện hành nằm ở [Silver NSO v2](r4_nso_silver_v2.md).

**17/12/2026 · PASS ở phạm vi shadow.** Đã thử toàn bộ lịch sử trong sáu workbook trên Hadoop Iceberg tạm. V14.37 ngoài phạm vi Dashboard V4. Không đổi Bronze, catalog phục vụ, 27 bảng Gold hiện hành hay lịch chạy.

## Từ workbook đến một phiên bản có thể đọc lại

1. [Parser](../../src/procurement/silver/nso/parser.py) đọc một ZIP duy nhất. Mỗi mã cần đúng một file. Kiểm nhãn, năm, khối số liệu, số thập phân và ký hiệu thiếu trước ghi.
2. [Release](../../src/procurement/silver/nso/release.py) kiểm grain, số dòng và vị trí các ô thiếu của bộ đã xem xét. Nguồn bổ sung năm hoặc lấp ô thiếu cần review thay đổi coverage. Giữ file XLSX gốc trong thư mục raw theo SHA-256. File trùng tên có nội dung khác làm dừng tác vụ.
3. Một lần append các workbook mới vào bảng Silver dùng chung. Đối chiếu đầy đủ các dòng đã có, sau đó kiểm lại toàn bộ phiên bản trên snapshot xác định. Manifest JSON chứa catalog, namespace, snapshot, parser version và sáu SHA-256. ID là SHA-256 của manifest. File được tạo bằng hard link sau khi ghi hoàn tất. Không tự trỏ đến bản mới nhất.
4. [Gold](../../src/procurement/gold/core/economy.py) đọc theo ID, xác minh checksum và so sánh từng dòng Silver với kết quả đọc file gốc. F09 là DataFrame với mã chỉ tiêu, breakdown, nguồn, đơn vị, cơ sở giá, trạng thái và năm. E01/E02 hiện là phần NSO trong Spark. Chưa đăng ký bảng hoặc view phục vụ thường trực.

| Nguồn | Dòng | NULL | Lưu ý |
|---|---:|---:|---|
| V04.02 | 32 | 1 | ICOR và đầu tư/GDP |
| V03.10 | 552 | 0 | Chỉ số và tăng trưởng bằng chỉ số trừ 100 |
| V03.12 | 552 | 0 | Số liệu gốc. Giá trị chuẩn hóa để NULL |
| V02.63 | 560 | 0 | Giữ riêng cả nước, vùng và tỉnh |
| V03.16 | 440 | 80 | 11 loại chi × 2 khối × 20 năm. Không tạo năm 2006. Đơn vị tỷ đồng, header không ghi rõ cơ sở giá |
| V04.08 | 192 | 3 | 3 nguồn × 4 khối × 16 năm. Chỉ số năm 2010 thiếu. Không lấy tỷ trọng hoặc giá so sánh làm số tiền hiện hành |
| **Tổng** | **2.328** | **84** | **2.244 giá trị số** |

## Nghiệm thu

- **PASS** 571 test nhanh, 71 deselected, 42 cảnh báo. Ruff và Pyright đạt trên module thay đổi. [Test parser](../../tests/unit/silver/test_nso.py) và [test Iceberg](../../tests/unit/spark/test_nso_ingest.py).
- **PASS** 3 test tích hợp trong 18,17 giây trên máy local, gồm Spark khởi động, fixture và ZIP thật. Đây là thời gian test, chưa là benchmark production.
- **PASS** replay toàn bộ giữ snapshot và ID, trả NO_OP. Sửa ICOR 2025 trên bản sao từ 5,15 thành 5,25 tạo snapshot khác. Đọc ID cũ vẫn ra 5,15. Sửa hỏng manifest hoặc file raw trong thư mục test đều bị chặn.
- **PASS** E01 phần NSO trả 20 năm. Năm 2025 có 850.687 tỷ đồng đầu tư công và 382.891 tỷ đồng vốn doanh nghiệp nhà nước cùng nguồn khác, đều sơ bộ. Tổng chi 3.312.560 và chi đầu tư phát triển 1.039.053 tỷ đồng đều là ước tính. Không suy diễn tỷ lệ giải ngân.
- **PASS** E02 kiểm logic với mapping thử Hà Nội 2024, GRDP tăng 6,54% và thất nghiệp 1,77%. Thiếu mapping hoặc ánh xạ trùng thì dừng. Chỉ nhận mapping tường minh theo nguồn, năm, mã đích, phiên bản địa giới và bằng chứng. Tính xác thực của bằng chứng cần review độc lập.
- **BLOCKED** P08 cần metadata đơn vị và giá. P07/P09 khi nối VNEPS cần đối chiếu địa giới có hiệu lực. Chưa duyệt dữ liệu 2025 theo địa giới mới. Chưa ghép chỉ tiêu đấu thầu đủ năm cho E01/E02, chưa phát hành Dashboard V4.

## Chạy lại và phục hồi

Dùng JDK 21, R0_ICEBERG_JAR của Spark 4.0 Iceberg 1.10.0 và NSO_DATASETS_ZIP trỏ tới ZIP đã kiểm. Thiếu ZIP thì các bài dùng dữ liệu thật sẽ skip.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
.venv/bin/pytest -q -m integration tests/unit/spark/test_nso_ingest.py
```

Lệnh dưới ghi vào catalog Spark được cấu hình. Chỉ chạy trên catalog cô lập, đường dẫn archive riêng và namespace shadow dành cho release.

```bash
.venv/bin/python -m procurement.silver.nso.release "$NSO_DATASETS_ZIP" \
  --archive /path/to/shadow-nso --namespace shadow_nso_release --master 'local[2]'
```

Dùng ID trả về với economic_indicators(spark, archive, release), sau đó gọi national_macro hoặc provincial_macro với mapping đã duyệt. Khi cần quay lại, chọn ID trước và giữ nguyên dữ liệu. Nếu append đã xong nhưng thiếu manifest, chạy lại đúng ZIP để kiểm và tạo manifest. Nếu snapshot hết hạn, phải dựng lại trên shadow từ raw và đối soát trước khi dùng ID mới.

**Giới hạn vận hành.** Một archive POSIX chung cho mỗi namespace, khóa file cục bộ giữa các tiến trình release. Không chạy đồng thời CLI pilot từng file vào cùng bảng. Cần lưu trữ bền vững, kiểm tra retention, backup và cơ chế điều phối writer trước triển khai phân tán. Phiên này chỉ dùng thư mục tạm. Không tạo release lâu dài.
