# R4.N · Pilot Silver NSO V04.02

> Báo cáo lịch sử v1. Schema và lệnh nạp hiện hành nằm ở [Silver NSO v2](r4_nso_silver_v2.md).

**Phạm vi nghiệm thu:** Workbook quốc gia V04.02, hai chỉ tiêu theo năm 2010–2025. Pilot tách khỏi các khóa VNEPS và mapping địa giới tỉnh đang chờ bằng chứng. Mọi lượt ghi bên dưới dùng warehouse Iceberg tạm.

## Thay đổi

- [Parser](../../src/procurement/silver/nso/parser.py) đọc workbook trực tiếp hoặc đúng member `V04.02.xlsx` trong ZIP. Kiểm sheet/header và số liệu trước tạo bảng. Tách năm khỏi nhãn sơ bộ/ước tính và giữ raw cell, vị trí sheet/cell, checksum workbook, parser version và mã lý do trống.
- [Ingest](../../src/procurement/silver/nso/ingest.py) dùng TableSpec để bootstrap/validate `shadow_*.nso_observation`, Iceberg v2 unpartitioned Parquet/ZSTD. Một snapshot commit cho một workbook. Grain của phiên bản parse là country × year × indicator trong mỗi SHA256/workbook và parser version.
- Cùng workbook/version có các dòng khớp trả `NO_OP`. Các phiên bản workbook khác giữ riêng từng SHA256. Nếu dữ liệu đã có cho cùng hash/version lệch khỏi kết quả parse thì dừng và báo lỗi. Bảng giữ provenance nguyên bản để chọn phiên bản phát hành sau này.

## Kết quả

| Kiểm tra | Trạng thái |
|---|---|
| Workbook thật `V04.02.xlsx` từ ZIP nguồn | PASS. 32 dòng, 31 giá trị số, 1 dòng thiếu. SHA256 `eb001b9f0cc8dec6f6a0d6513ab2a220d2f01376cb7700787d969dde18051d02`. |
| Missing và phân biệt price basis | PASS. ICOR 2010 là NULL từ `..`, tỷ lệ đầu tư/GDP năm đó là 38,14%. ICOR dùng giá so sánh 2010, đầu tư/GDP dùng giá thực tế. |
| Nhãn 2025 | PASS. ICOR 5,15 và tỷ lệ đầu tư/GDP 32,31%, cùng `PROVISIONAL`. Các nhãn chưa nêu trạng thái lưu `UNMARKED`. |
| Nạp rồi nạp lại workbook thật | PASS. Lượt đầu PUBLISHED, lượt sau NO_OP, giữ cùng snapshot và 32 dòng. |
| Ghi bản chỉnh với hash mới | PASS trên fixture Iceberg. Cùng chỉ tiêu và năm giữ được số cũ/mới dưới hai checksum. |
| Từ chối layout hoặc giá trị thiếu bằng chứng | PASS. Unit parse gồm missing, header lệch, NaN, trùng và thiếu năm. Ingest chặn namespace ngoài `shadow_`. |

## Chạy lại và bước tiếp theo

```bash
uv run --locked --no-sync pytest tests/unit/silver/test_nso.py
uv run --locked --no-sync pytest -m integration tests/unit/spark/test_nso_ingest.py
uv run --locked --no-sync python -m procurement.silver.nso.ingest \
  /path/to/nso_datasets.zip --namespace shadow_nso_silver --master 'local[2]'
```

Lệnh pytest Iceberg dùng JDK 21 và `R0_ICEBERG_JAR`. Lệnh CLI nạp vào catalog được cấu hình trong Spark, nên cấu hình endpoint warehouse cô lập cho lượt thử. File nguồn của lần này giữ tại ZIP đính kèm. Đường lưu file raw độc lập có checksum và release metadata vẫn là việc trước rollout.

Đã kiểm [ba workbook địa phương](r4_nso_geo.md). Tiếp theo mở rộng hai workbook còn lại, chốt canonical release cho F09 và ghép E01/E02 sau khi kiểm grain, unit, current/constant basis và crosswalk. Pilot hiện chưa publish Gold KPI hay dashboard V4. [Kế hoạch](REFACTOR_IMPLEMENTATION_PLAN.md) · [Hợp đồng KPI](TABLE_AND_KPI_CONTRACTS.md)
