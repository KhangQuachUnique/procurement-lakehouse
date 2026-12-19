# R4.N · Ba workbook theo địa phương

> Báo cáo lịch sử v1. Schema và lệnh nạp hiện hành nằm ở [Silver NSO v2](r4_nso_silver_v2.md).

**PASS trên Iceberg tạm ngày 17/12/2026.** [Parser](../../src/procurement/silver/nso/parser.py) dùng chung bộ đọc XLSX và kiểm tra ma trận địa phương × năm 2018–2025. [CLI](../../src/procurement/silver/nso/ingest.py) nhận `--dataset`, mặc định V04.02 để giữ tương thích. Không đổi schema, không chạy migration. Mỗi workbook commit độc lập, chưa có release chung.

| Workbook thật | Dòng | Kiểm chứng |
|---|---:|---|
| V03.10 | 552 | 504 tỉnh-năm, 48 vùng-năm, 552 khóa riêng. Hà Nội H5 sơ bộ 2024 là 106,54. Phép kiểm P07 trừ 100 ra 6,54%. 69 ô 2025 đều ước tính. |
| V03.12 | 552 | Giữ GRDP/người dạng raw, toàn bộ unit và price basis là UNKNOWN. P08 BLOCKED. |
| V02.63 | 560 | Thêm 8 dòng cả nước, thất nghiệp trong độ tuổi năm 2025 sơ bộ 2,21%. Giữ nhãn Huế riêng. |
| V04.02 | 32 | 31 số và 1 NULL. [Pilot quốc gia](r4_nso_v0402_pilot.md) |

**Quy ước Silver.** Trong mỗi dataset, SHA256 và parser version, grain là địa phương × năm × chỉ tiêu. VNM là cả nước. Khóa địa phương gồm tiền tố NSO, cấp và nguyên nhãn nguồn. Kiểm tập nhãn theo từng file, giữ cả cách viết Ð và Đ. Chưa dùng khóa này để nối VNEPS. P07 và P09 BLOCKED ở bước phát hành theo tỉnh đến khi có crosswalk theo thời gian và chính sách chọn release. Không cộng tỷ lệ vùng với tỉnh.

**Kiểm thử.** 568 test nhanh PASS, 71 deselected, 42 cảnh báo. Ruff và Pyright PASS trên phần NSO. Hai test Iceberg PASS trong 15,06 giây gồm fixture chỉnh số liệu và ZIP thật. Cả bốn lần replay đều NO_OP, snapshot giữ nguyên với 1.696 dòng. Unit từ chối sai tiêu đề, sai năm, trùng địa phương, thừa cột, số âm hoặc mất độ chính xác và ma trận GRDP rỗng.

Chạy từ repo với JDK 21, R0_ICEBERG_JAR trỏ tới Iceberg Spark runtime 1.10.0 và NSO_DATASETS_ZIP trỏ tới ZIP nguồn. Thiếu ZIP thì test workbook thật sẽ skip.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
.venv/bin/pytest -q -m integration tests/unit/spark/test_nso_ingest.py
```

**Rollback và bước kế tiếp.** Warehouse tạm tự giải phóng khi kết thúc kiểm thử. Chưa ghi catalog đang phục vụ. Khi chạy shadow lâu dài, giữ nguyên phiên bản cũ và chọn lại checksum, parser version đã kiểm chứng. Tiếp theo xử lý V03.16 và V04.08, kiểm riêng khối giá trị, cơ cấu và chỉ số. Cần lưu raw có checksum và manifest chọn phiên bản trước F09.
