# R4.N · Silver NSO phiên bản 2

**PASS trên shadow ngày 17/12/2026.** Một bảng vật lý cho cả sáu workbook. Thay thế thiết kế pilot 17 cột. Chỉ dùng warehouse Iceberg tạm trong kiểm thử.

## Hợp đồng

[TableSpec](../../src/procurement/silver/nso/schema.py) khai báo `nso_observation` với Iceberg v2, Parquet ZSTD, không partition và không sort. Một lần ghi toàn bảng dùng một Spark partition cho 2.328 dòng.

| Cột | Kiểu | Vai trò |
|---|---|---|
| dataset_code | STRING | Mã workbook |
| year | INT | Năm thống kê |
| geo_code | STRING | VN, R01–R06 hoặc mã nhãn tỉnh nguồn |
| geo_level | STRING | COUNTRY, REGION, PROVINCE |
| indicator_code | STRING | Chỉ tiêu, chẳng hạn INVESTMENT |
| breakdown_code | STRING | TOTAL, PUBLIC, SOE_OTHER hoặc loại chi |
| unit_code | STRING | Đơn vị gốc |
| price_basis | STRING | CURRENT, CONSTANT, NA, UNKNOWN hoặc UNSPECIFIED |
| base_year | INT nullable | Năm gốc khi có |
| value | DECIMAL(24,6) nullable | Không tự làm tròn, thiếu giữ NULL |
| publication_status | STRING | UNMARKED, PROVISIONAL, ESTIMATE |

Chín cột đầu trong bảng mô tả trên là khóa nghiệp vụ trong một snapshot. Hai giá trị base_year cùng NULL được xem là bằng nhau khi kiểm trùng. Mỗi chỉ tiêu có thể được điều chỉnh số hoặc trạng thái mà không thay khóa.

[Reference](../../src/procurement/silver/nso/reference.py) gán mã nhãn theo danh mục 63 tỉnh của dự án, giữ số 0 đầu. R01–R06 là mã vùng nội bộ. Huế của V02.63 dùng NSO_HUE, Thừa Thiên Huế của GRDP dùng 46. Không coi mã nhãn là bằng chứng địa giới. Gold cần mapping theo dataset, geo_code và thời gian. V03.12 vẫn giữ số gốc và chặn giá trị chuẩn hóa khi thiếu metadata.

## Ghi và phục hồi

Chạy với catalog Spark cô lập và namespace shadow mới. Dùng một đường dẫn POSIX chung cho mỗi đích. Lệnh release thay thế lệnh pilot ingest từng file.

```bash
.venv/bin/python -m procurement.silver.nso.release "$NSO_DATASETS_ZIP" \
  --archive /path/to/shadow-nso-v2 --namespace shadow_nso_v2 --master 'local[2]'
```

1. [Workbook](../../src/procurement/silver/nso/workbook.py) và [parser](../../src/procurement/silver/nso/parser.py) đọc sáu file. Tọa độ và lý do thiếu dùng trong bộ nhớ để kiểm đúng ô, số dòng và số NULL. Thay đổi coverage cần kiểm lại trước khi nạp.
2. [Release](../../src/procurement/silver/nso/release.py) lưu raw theo SHA-256. Manifest giữ checksum từng file, parser version 2 và snapshot. Khóa file chỉ điều phối writer dùng chung archive.
3. [Ingest](../../src/procurement/silver/nso/ingest.py) kiểm schema. Snapshot lưu dấu vân tay chung của sáu checksum và parser version. Khớp thì kiểm lại toàn bộ dòng và trả NO_OP. Khác thì overwrite nguyên bảng trong một commit Iceberg. Từ chối snapshot không có dấu vân tay. Refresh rỗng hoặc thiếu file không đổi snapshot.
4. Chỉ tạo manifest sau đối soát. Nếu commit đã thành công nhưng chưa tạo được manifest, chạy lại đúng ZIP. [Gold](../../src/procurement/gold/core/economy.py) đọc snapshot theo ID đã chọn, lọc đúng chỉ tiêu × phân loại × cơ sở giá. Chọn ID v2 trước để quay lại. Đọc trực tiếp main có thể thấy dữ liệu trước khi manifest hoàn tất.
5. Không ALTER hoặc xóa bảng pilot. Nếu có bản 17 cột, dựng lại từ XLSX ở namespace mới và giữ reader v1 cùng manifest cũ cho tới khi đối soát xong. Reader v2 từ chối manifest v1. Cần giữ snapshot và raw cho thời hạn phục hồi.

## Bằng chứng

- PASS đối soát parser cũ và mới theo dataset × ô Excel của sáu file. Khớp 2.328 ô về giá trị, năm, cấp địa lý, trạng thái, đơn vị, năm gốc và lý do thiếu sau chuẩn hóa nhãn. 2.328 khóa riêng, 2.244 số và 84 NULL.
- PASS 574 test nhanh, 71 deselected, 42 cảnh báo. Ruff trên src và tests, Pyright trên NSO và Gold economy, git diff --check đều đạt.
- PASS 3 test Iceberg trong 17,91 giây. ZIP thật cho kết quả 20 năm quốc gia. ICOR 2024 là 5,79 và 2025 là 5,15. Đổi ICOR 2025 trong bản sao sang 5,25 vẫn có 2.328 dòng hiện hành, đọc ID cũ vẫn cho 5,15. Replay không đổi snapshot. Kiểm tra dữ liệu rỗng, thiếu, sai checksum và trùng mapping.
- BLOCKED công bố KPI theo tỉnh cho đến khi xác minh địa giới và đơn vị P08. Chưa chạy scheduler, chưa đổi namespace phục vụ. Cần kiểm tra backup và retention trước cutover.

Chạy lại với JDK 21, R0_ICEBERG_JAR và NSO_DATASETS_ZIP. CI chạy fixture độc lập, bài kiểm tra file thật sẽ skip nếu thiếu ZIP.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
.venv/bin/pytest -q -m integration tests/unit/spark/test_nso_ingest.py
```
