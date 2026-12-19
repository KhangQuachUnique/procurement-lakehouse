# R4 · Đấu thầu và NSO theo năm

> Lượt kiểm ban đầu trên 63 tỉnh. [Cập nhật VN_34 và Huế](r4_vn34.md) thay thế kết luận cũ về độ phủ P09.

Thử nghiệm ngày 18/12/2026 trong shadow. Mốc chốt chung 31/12/2024, đọc lịch sử trên các snapshot R0 để tính lại hai năm 2023 và 2024. Năm 2023 dùng thông tin hiệu chỉnh có trên tập đầu vào đến ngày chốt chung. Không tái tạo những gì người dùng đã thấy vào cuối năm 2023. Giữ nguyên namespace đang phục vụ, Bronze, scheduler và bundle Superset.

## Kết quả toàn quốc E01

| Chỉ tiêu | 2023 | 2024 |
|---|---:|---:|
| KQLCNT theo ngày công bố | 359.282 | 521.066 |
| Lô đủ điều kiện cộng VND | 621.239 | 840.499 |
| Giá trúng quan sát, tỷ VND | 571.150,36 | 645.307,27 |
| Trong đó chưa phân bổ cho một tỉnh, tỷ VND | 111.443,79 | 101.163,92 |
| Gói có liên kết và bằng chứng trúng, đếm riêng theo năm | 334.699 | 484.884 |
| Vòng có số nhà thầu đủ điều kiện | 139.243 | 154.513 |
| Nhà thầu bình quân mỗi vòng đủ điều kiện | 1,789 | 1,898 |
| Tỷ lệ vòng có một nhà thầu | 63,43% | 58,91% |
| Vòng so sánh giá được | 122.505 | 146.642 |
| Chênh lệch giá mô tả | 5,1293% | 5,7996% |
| Đầu tư công NSO, tỷ VND | 640.109,8 | 672.031 |
| ICOR | 8,00 | 5,79 |

Các tổng VNEPS và NSO có phạm vi khác nhau. M13 và S10 chỉ đặt cạnh nhau theo năm. Không tính tỷ lệ giải ngân hoặc suy diễn tiết kiệm ngân sách. [Bằng chứng](runtime/r4_annual_economy.json) giữ số gốc, trạng thái NSO, ID snapshot và release. UNMARKED chỉ có nghĩa ô năm không ghi nhãn trạng thái.

- [Tổng hợp năm](../../src/procurement/gold/marts/economy.py) thực hiện riêng từng nguồn trước khi ghép. F05 dùng ngày công bố kết quả, tổng lô đủ điều kiện và số gói distinct. V05 dùng ngày mở thực tế của vòng thành công. V04 dùng ngày công bố kết quả hoàn thành và tỷ số hai tổng trên cùng tập so sánh. Giá VND giữ decimal, hiển thị bảng theo tỷ đồng.
- Kiểm đủ 731 manifest mỗi nguồn KHLCNT, thông báo, mở thầu và KQLCNT qua PostgreSQL chỉ đọc. KQLCNT và KHLCNT không có ngày rỗng. TBMT và mở thầu có 13 ngày cùng rỗng từ 21–26/01/2023 và 08–14/02/2024. Có manifest không chứng minh nguồn đầy đủ tuyệt đối. Không xóa, tự bù số hoặc tự refresh lại ngày trống.
- [Trino](../../tests/validation/gold_annual_r0_trino.sql) đối soát độc lập số lô có giá và tổng VND khớp Spark đến sáu số lẻ. Kiểm lô trên R0 có 742.426 dòng năm 2023, 960.758 dòng năm 2024, không thiếu hoặc trùng mã lô trong từng revision. SQL đối chứng giới hạn cho R0, không dùng làm đường đọc incremental.
- [Chương trình tạo đầu vào](../../tests/validation/gold_annual_inputs.py) dùng Silver R0 v1. Ba thuộc tính notify_id, bid_form, is_internet chưa có ở snapshot này được để NULL. Không có KPI năm nào trong phép chạy này dựa vào ba thuộc tính đó.

## Kết quả cấp tỉnh E02

- 126 khóa tỉnh × năm × phiên bản địa giới. Kiểm riêng hai bảng địa điểm với danh mục hiện có. Mã 824 toàn quốc và 825 ngoài lãnh thổ nằm ngoài tập đơn tỉnh. Tổng P02 của 63 tỉnh cộng nhóm chưa phân bổ khớp E01 từng năm. P03 đếm gói một lần trong năm, không cộng số distinct tháng.
- Ánh xạ thử theo mã hai chữ số và danh mục 63 tỉnh nội bộ. P04, P05, P06 và P07 có 63 tỉnh mỗi năm. P09 có 62 tỉnh. V02.63 dùng nhãn Huế và mã NSO_HUE nên giữ NULL ở GEO_TTH. P10 lấy trung bình không trọng số, có mẫu số riêng. P08 vẫn BLOCKED do thiếu đơn vị và cơ sở giá V03.12.
- P11–13 dùng từng cặp đầy đủ trong cùng phiên bản địa giới. Kiểm 5 chỉ tiêu X với 2 chỉ tiêu Y theo cùng năm và độ trễ một năm. Chỉ tính Pearson khi có từ 3 cặp và hai phương sai dương. Tính trung vị trên cùng mẫu, nhóm cao gồm cả bằng trung vị. Không suy ra nguyên nhân. Năm 2024 không có cặp trễ sang 2025 trong tập đã chọn, n bằng 0 và hệ số NULL.
- Tích hợp năm 2025 trở đi và phát hành bản đồ còn BLOCKED cho đến khi có bằng chứng địa giới theo thời gian. Không coi ánh xạ thử là quyết định chính thức. Chưa phát hành Dashboard hoặc bắt đầu R5.

## Nghiệm thu

**PASS shadow** cho E01/E02 trong phạm vi trên. 574 test nhanh đạt, 72 deselected và 42 cảnh báo. 15 test Spark Gold V4 đạt trong 41,49 giây. Một test tích hợp riêng với sáu workbook thật đạt trong 34,06 giây, gồm đối chiếu Pearson và trung vị với thư viện statistics của Python. [Regression](../../tests/unit/spark/gold/test_economy_v4.py) phát hiện Spark tính corr trước CASE dẫn đến chia cho 0. Đã chuyển sang hiệp phương sai chia tích độ lệch chuẩn bằng try_divide, giữ nguyên chế độ ANSI. Ruff, Pyright module Mart mới và git diff --check đạt. Chưa kiểm độc lập từng gói hoặc từng vòng lịch sử trên Trino.

## Chạy lại và phục hồi

Dùng JDK 21, Spark local[2], driver 3 GB, 64 shuffle partitions. Đặt PYTHONPATH=src, R0_ICEBERG_JAR trỏ tới runtime Iceberg Spark 4.0 phiên bản 1.10.0, PYSPARK_SUBMIT_ARGS có JAR này và Iceberg AWS bundle 1.10.0. NSO_DATASETS_ZIP trỏ tới ZIP đã kiểm.

```bash
export ANNUAL_INPUTS="$(mktemp -d /tmp/r4-annual.XXXXXXXX)"
.venv/bin/python tests/validation/gold_annual_inputs.py awards "$ANNUAL_INPUTS"
.venv/bin/python tests/validation/gold_annual_inputs.py rounds "$ANNUAL_INPUTS"
.venv/bin/pytest -q -s -m integration tests/validation/test_annual_r0.py
.venv/bin/pytest -q tests/unit/spark/gold/test_economy_v4.py
```

Hai lệnh đầu chỉ ghi tổng hợp Parquet tạm. [Test ghép](../../tests/validation/test_annual_r0.py) tạo lại release NSO trong Hadoop Iceberg cục bộ tách biệt, ID thay đổi theo snapshot. Rollback bằng cách ngừng đọc kết quả thử. Không đổi phiên bản đã phục vụ. Trước R5 cần chốt các gate dữ liệu, so incremental với full rebuild và diễn tập rollback release.
