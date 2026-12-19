# R5 · E02 trên shadow, 18/12/2026

Bản `r4-annual-r0-2025-vn34-notice-v1` dùng cùng snapshot Silver với [bản gốc](r4_vn34_2020.md). Phần giá so sánh và cạnh tranh dùng lại tổng hợp cũ sau kiểm tra các snapshot, ngày chốt và release gốc. F05 chạy lại toàn bộ 2023–2025 với hai đầu vào bổ sung notice_revision và notice_location. [Số đối soát](runtime/r5_vn34.json).

## Quy tắc

[Gold Core F05](../../src/procurement/gold/core/result_v4.py) ưu tiên địa điểm gói. Chỉ lô có giá hợp lệ, thiếu package_key và thuộc GEO_UNKNOWN mới được xét. Dùng chung release, ngày chốt, phiên bản, số TBMT, số gói và kế hoạch. Chỉ nhận TBMT duy nhất, một revision hợp lệ, không có dấu hiệu hủy, đã công bố vào ngày kết quả hoặc sớm hơn, xác định một tỉnh và không xung đột ID gói. Không suy ra package_key. Giữ original_geography_key và geography_source (PACKAGE, NOTICE, UNKNOWN). Gói đa tỉnh giữ nguyên.

E02 cộng riêng notice_location_lots và notice_location_vnd. Hai giá trị này đã nằm trong tổng. Không cộng lại vào priced_scopes hoặc award_vnd. Một lô chưa có khóa gói vẫn được tính là unlinked kể cả khi đã có tỉnh.

| Năm | Lô bổ sung | Nghìn tỷ đồng | Tỷ lệ gán trước → sau |
|---|---:|---:|---:|
| 2023 | 27.870 | 59,97 | 80,55% → 91,05% |
| 2024 | 24.506 | 54,24 | 84,43% → 92,83% |
| 2025 | 27.814 | 75,29 | 82,80% → 91,95% |

## Kiểm thử và phục hồi

Chạy lại theo [hướng dẫn ba năm](r4_vn34_2020.md) với thư mục trống và --through 2025 cho cả hai lệnh. Chế độ lịch sử đến 2024 vẫn tái hiện bộ sáu workbook. Khi cần phục hồi quy tắc cũ, chọn bundle trước hoặc dựng lại F05 với recover_locations=False trong release riêng.

- PASS 6 test Spark F05 và kinh tế, gồm thông báo mơ hồ, bị hủy, công bố muộn, sai ID, rút thông báo và tổng tiền. Ruff, Pyright module thay đổi và git diff --check đạt.
- Giới hạn của phép thử incremental là thêm và ghi lại phân vùng năm trên cùng đầu vào đã chốt. Khi thay đổi Silver cần xét đủ các mã TBMT trước và sau thay đổi, tính lại cả nhóm từ F05 gốc. Chưa nghiệm thu luồng incremental toàn pipeline.
- Chưa thay đổi Superset đang chạy, lịch chạy và namespace hiện hành. P08 chưa xác nhận cơ sở giá, chỉ để ở trường ước tính trong CSV.
- PASS 102/102 tỉnh–năm khớp kịch bản độc lập về số lô bổ sung, tiền bổ sung và tiền đã phân bổ. Tổng toàn quốc, số kết quả, số gói, số lô, số lô chưa nối gói và tiền đa tỉnh giữ nguyên.
- PASS kiểm thử Iceberg cục bộ 32,07 giây gồm 30 tổ hợp thống kê. Ghi 68 dòng, thêm năm 2025 rồi ghi lại năm đó. Hai lần đọc đủ 102 dòng khớp tất cả cột với full. Đọc lại snapshot đầu trả đúng 68 dòng. Chỉ kiểm rollback phía reader, chưa đổi con trỏ production.
- [CSV](../../artifacts/e02_vn34_notice.csv) và [bản xem theo năm](../../artifacts/e02_vn34.html) là bản xuất tĩnh của lượt chạy này.
